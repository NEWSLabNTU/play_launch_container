// Copyright 2026 play_launch contributors
// Licensed under the Apache License, Version 2.0

#include "play_launch_container/ranked_executor.hpp"

#include <pthread.h>
#include <sched.h>
#include <sys/timerfd.h>
#include <time.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cinttypes>
#include <cstdlib>
#include <fstream>
#include <sstream>
#include <stdexcept>
#include <system_error>
#include <utility>

#include "rcl/error_handling.h"
#include "rclcpp/version.h"
#include "rcpputils/scope_exit.hpp"

namespace play_launch_container
{

namespace
{
using NodeBase = rclcpp::node_interfaces::NodeBaseInterface;

rclcpp::Logger logger() { return rclcpp::get_logger("ranked_executor"); }

// A member of rclcpp::Executor that is an object in some distributions and a
// shared pointer in others.
const rclcpp::GuardCondition & plain(const rclcpp::GuardCondition & g) { return g; }
const rclcpp::GuardCondition & plain(const rclcpp::GuardCondition::SharedPtr & g) { return *g; }

rclcpp::GuardCondition & guard_of(rclcpp::GuardCondition & g) { return g; }
rclcpp::GuardCondition & guard_of(const rclcpp::GuardCondition::SharedPtr & g) { return *g; }

const rcl_guard_condition_t * changes_of(NodeBase & node)
{
#if RCLCPP_VERSION_GTE(28, 0, 0)
  return &node.get_shared_notify_guard_condition()->get_rcl_guard_condition();
#else
  return &node.get_notify_guard_condition().get_rcl_guard_condition();
#endif
}

// A fixed-priority thread that stays busy keeps out the threads of its own
// priority on its CPU. The middleware's receiving thread is one, so without
// this a message that arrived is not seen until every ready callback has run.
void let_equals_run()
{
  // Under SCHED_DEADLINE a yield gives up the rest of the budget.
  const int policy = sched_getscheduler(0) & ~SCHED_RESET_ON_FORK;
  if (policy == SCHED_FIFO || policy == SCHED_RR) {
    sched_yield();
  }
}

int64_t clock_ns(clockid_t clock)
{
  timespec t{};
  clock_gettime(clock, &t);
  return t.tv_sec * 1000000000LL + t.tv_nsec;
}

// Whether the timer follows a clock that someone else moves (`use_sim_time`).
bool on_simulated_time(const rcl_timer_t * timer)
{
  rcl_clock_t * clock = nullptr;
  bool moved = false;
  return rcl_timer_clock(const_cast<rcl_timer_t *>(timer), &clock) == RCL_RET_OK &&
         clock->type == RCL_ROS_TIME &&
         rcl_is_enabled_ros_time_override(clock, &moved) == RCL_RET_OK && moved;
}

// When a timer is ready next, in ns of the monotonic clock; 0 for one that is
// cancelled. rcl tells how long that is from now, on every distribution and for
// every clock. Read again when something came in between, since an alarm that is
// early rings twice for one timer.
int64_t next_of(const rcl_timer_t * timer)
{
  constexpr int64_t kNothingBetween = 2000;
  int64_t at = 0;
  for (int i = 0; i < 100; ++i) {
    const int64_t before = clock_ns(CLOCK_MONOTONIC);
    int64_t left = 0;
    if (rcl_timer_get_time_until_next_call(timer, &left) != RCL_RET_OK) {
      rcl_reset_error();
      return 0;
    }
    const int64_t after = clock_ns(CLOCK_MONOTONIC);
    at = after + std::max<int64_t>(left, 0) + 1;
    if (after - before <= kNothingBetween) {
      break;
    }
  }
  return at;
}

void check(rcl_ret_t ret, const char * what)
{
  if (ret != RCL_RET_OK) {
    const std::string why = rcl_get_error_string().str;
    rcl_reset_error();
    throw std::runtime_error(std::string("ranked executor: ") + what + ": " + why);
  }
}
}  // namespace

std::shared_ptr<const CallbackRanks> CallbackRanks::from_env()
{
  const char * path = std::getenv(kEnv);
  if (path == nullptr || *path == '\0') {
    return nullptr;
  }
  std::ifstream file(path);
  if (!file) {
    throw std::runtime_error(std::string(kEnv) + ": cannot read " + path);
  }
  std::ostringstream text;
  text << file.rdbuf();
  return std::make_shared<const CallbackRanks>(parse(text.str()));
}

CallbackRanks CallbackRanks::parse(const std::string & text)
{
  CallbackRanks out;
  std::istringstream lines(text);
  std::string line;
  while (std::getline(lines, line)) {
    if (line.empty()) {
      continue;
    }
    std::istringstream fields(line);
    std::string node, kind, name, rank;
    const bool whole = std::getline(fields, node, '\t') && std::getline(fields, kind, '\t') &&
                       std::getline(fields, name, '\t') && std::getline(fields, rank);
    if (!whole || (kind != "topic" && kind != "timer" && kind != "service")) {
      throw std::runtime_error("callback ranks: not a callback: " + line);
    }
    out.ranks_[{node, kind, name}] = std::stoll(rank);
  }
  return out;
}

int64_t CallbackRanks::find(
  const std::string & node, const char * kind, const std::string & name) const
{
  const auto it = ranks_.find({node, kind, name});
  return it == ranks_.end() ? kUnranked : it->second;
}

int64_t CallbackRanks::of_topic(const std::string & node, const std::string & topic) const
{
  return find(node, "topic", topic);
}

int64_t CallbackRanks::of_service(const std::string & node, const std::string & service) const
{
  return find(node, "service", service);
}

int64_t CallbackRanks::of_timer(const std::string & node, int64_t period_ns) const
{
  int64_t rank = kUnranked;
  for (const auto & entry : ranks_) {
    if (std::get<0>(entry.first) == node && std::get<1>(entry.first) == "timer") {
      const int64_t stated = std::stoll(std::get<2>(entry.first));
      if (std::abs(stated - period_ns) <= stated / 1000) {
        rank = std::max(rank, entry.second);
      }
    }
  }
  return rank;
}

bool CallbackRanks::has_node(const std::string & node) const { return !of_node(node).empty(); }

std::vector<CallbackRanks::Named> CallbackRanks::of_node(const std::string & node) const
{
  std::vector<Named> out;
  for (const auto & entry : ranks_) {
    if (node.empty() || std::get<0>(entry.first) == node) {
      out.push_back({std::get<1>(entry.first), std::get<2>(entry.first)});
    }
  }
  return out;
}

Alarm::Alarm(std::function<void()> ring)
: ring_(std::move(ring)), fd_(timerfd_create(CLOCK_MONOTONIC, TFD_CLOEXEC))
{
  if (fd_ < 0) {
    throw std::system_error(errno, std::generic_category(), "ranked executor: timerfd_create");
  }
  thread_ = std::thread([this] { run(); });
  // Named in play_launch's `threads.json`.
  pthread_setname_np(thread_.native_handle(), "timer_alarm");
}

Alarm::~Alarm()
{
  done_ = true;
  set(1);
  thread_.join();
  close(fd_);
}

void Alarm::set(int64_t at)
{
  itimerspec time{};
  time.it_value.tv_sec = at / 1000000000LL;
  time.it_value.tv_nsec = at % 1000000000LL;
  timerfd_settime(fd_, TFD_TIMER_ABSTIME, &time, nullptr);
}

void Alarm::run()
{
  int64_t before = clock_ns(CLOCK_THREAD_CPUTIME_ID);
  while (!done_) {
    uint64_t rings = 0;
    if (read(fd_, &rings, sizeof(rings)) < 0) {
      if (errno == EINTR) {
        continue;
      }
      return;
    }
    if (!done_) {
      ring_();
      ++rings_;
      // From its last sleep to the next, but for the going to sleep itself.
      const int64_t cpu = clock_ns(CLOCK_THREAD_CPUTIME_ID);
      longest_ns_ = std::max<int64_t>(longest_ns_, cpu - before);
      before = cpu;
    }
  }
}

RankedExecutor::RankedExecutor(
  std::shared_ptr<const CallbackRanks> ranks, const rclcpp::ExecutorOptions & options)
: rclcpp::Executor(options), ranks_(std::move(ranks))
{
  check(
    rcl_wait_set_init(
      &wait_, 0, 2, 0, 0, 0, 0, context_->get_rcl_context().get(), rcl_get_default_allocator()),
    "create the wait set");
  alarm_ = std::make_unique<Alarm>([this] {
    try {
      guard_of(interrupt_guard_condition_).trigger();
    } catch (const std::exception &) {
      // The context has been shut down, which ends the wait as well.
      rcl_reset_error();
    }
  });
}

void RankedExecutor::set_alarm(const std::vector<Held> & held)
{
  int64_t next = 0;
  for (const auto & h : held) {
    const auto timer = h.timer ? h.timer->get_timer_handle() : nullptr;
    if (!timer || on_simulated_time(timer.get())) {
      continue;
    }
    if (const int64_t at = next_of(timer.get()); at != 0) {
      next = next == 0 ? at : std::min(next, at);
    }
  }
  alarm_->set(next);
}

RankedExecutor::~RankedExecutor()
{
  if (alarm_ && alarm_->rings() > 0) {
    // For `terms.timer_alarm` of play_launch's response-time analysis.
    RCLCPP_INFO(
      logger(), "the timer alarm rang %" PRId64 " times, for at most %.1f us of CPU time",
      alarm_->rings(), alarm_->longest_ns() / 1000.0);
  }
  if (rcl_wait_set_fini(&wait_) != RCL_RET_OK) {
    rcl_reset_error();
  }
}

void RankedExecutor::add_node(Node node, bool notify)
{
  {
    std::lock_guard<std::mutex> lock(nodes_mutex_);
    nodes_.push_back(node);
    nodes_changed_ = true;
  }
  // Claims the node, so that no second executor takes it, and wakes the wait.
  rclcpp::Executor::add_node(node, notify);
}

void RankedExecutor::remove_node(Node node, bool notify)
{
  {
    std::lock_guard<std::mutex> lock(nodes_mutex_);
    nodes_.erase(
      std::remove_if(
        nodes_.begin(), nodes_.end(),
        [&](const NodeBase::WeakPtr & n) { return n.expired() || n.lock() == node; }),
      nodes_.end());
    nodes_changed_ = true;
  }
  rclcpp::Executor::remove_node(node, notify);
}

void RankedExecutor::collect(const std::vector<NodeBase::SharedPtr> & nodes)
{
  // A waitable that was ready and has not run stays so.
  std::vector<rclcpp::Waitable::SharedPtr> pending;
  for (const auto & e : entries_) {
    if (auto w = e.waitable.lock(); w && e.pending) {
      pending.push_back(w);
    }
  }
  entries_.clear();
  for (const auto & node : nodes) {
    const std::string name = node->get_fully_qualified_name();
    const size_t from = entries_.size();
    node->for_each_callback_group([&](rclcpp::CallbackGroup::SharedPtr group) {
      if (!group->automatically_add_to_executor_with_node()) {
        return;
      }
      // Each `find` stops at the first entity its function accepts: none.
      group->find_timer_ptrs_if([&](const rclcpp::TimerBase::SharedPtr & t) {
        Entry e;
        int64_t period = 0;
        if (rcl_timer_get_period(t->get_timer_handle().get(), &period) == RCL_RET_OK) {
          e.rank = ranks_->of_timer(name, period);
        }
        e.timer = t;
        entries_.push_back(e);
        return false;
      });
      group->find_subscription_ptrs_if([&](const rclcpp::SubscriptionBase::SharedPtr & s) {
        Entry e;
        e.rank = ranks_->of_topic(name, s->get_topic_name());
        e.subscription = s;
        entries_.push_back(e);
        return false;
      });
      group->find_service_ptrs_if([&](const rclcpp::ServiceBase::SharedPtr & s) {
        Entry e;
        e.rank = ranks_->of_service(name, s->get_service_name());
        e.service = s;
        entries_.push_back(e);
        return false;
      });
      group->find_client_ptrs_if([&](const rclcpp::ClientBase::SharedPtr & c) {
        Entry e;
        e.client = c;
        entries_.push_back(e);
        return false;
      });
      group->find_waitable_ptrs_if([&](const rclcpp::Waitable::SharedPtr & w) {
        Entry e;
        // A message from this process arrives through one of these, not
        // through its subscription.
        if (
          auto local =
            std::dynamic_pointer_cast<rclcpp::experimental::SubscriptionIntraProcessBase>(w)) {
          e.rank = ranks_->of_topic(name, local->get_topic_name());
        }
        e.waitable = w;
        e.pending = std::find(pending.begin(), pending.end(), w) != pending.end();
        entries_.push_back(e);
        return false;
      });
    });
    if (std::find(reported_.begin(), reported_.end(), name) == reported_.end()) {
      reported_.push_back(name);
      report(*node, from);
    }
  }
}

void RankedExecutor::report(const NodeBase & node, size_t from)
{
  const std::string name = node.get_fully_qualified_name();
  const auto stated = ranks_->of_node(name);
  if (stated.empty()) {
    return;
  }
  size_t ranked = 0;
  for (size_t i = from; i < entries_.size(); ++i) {
    ranked += entries_[i].rank != CallbackRanks::kUnranked && !entries_[i].waitable.lock();
  }
  RCLCPP_INFO(logger(), "%s: %zu callbacks run by rank", name.c_str(), ranked);
  for (const auto & s : stated) {
    const bool found = std::any_of(entries_.begin() + from, entries_.end(), [&](const Entry & e) {
      if (auto t = e.timer.lock(); t && s.kind == "timer") {
        int64_t period = 0;
        const int64_t want = std::stoll(s.name);
        return rcl_timer_get_period(t->get_timer_handle().get(), &period) == RCL_RET_OK &&
               std::abs(want - period) <= want / 1000;
      }
      if (auto sub = e.subscription.lock(); sub && s.kind == "topic") {
        return s.name == sub->get_topic_name();
      }
      auto service = e.service.lock();
      return service && s.kind == "service" && s.name == service->get_service_name();
    });
    if (!found) {
      RCLCPP_WARN(
        logger(), "%s has no %s %s%s, which its contract states: it is not ranked", name.c_str(),
        s.kind.c_str(), s.name.c_str(), s.kind == "timer" ? " ns" : "");
    }
  }
}

bool RankedExecutor::is_ready(const Held & held)
{
  if (held.subscription) {
    return wait_.subscriptions[held.index] != nullptr;
  }
  if (held.timer) {
    return wait_.timers[held.index] != nullptr;
  }
  if (held.service) {
    return wait_.services[held.index] != nullptr;
  }
  if (held.client) {
    return wait_.clients[held.index] != nullptr;
  }
#if RCLCPP_VERSION_GTE(28, 0, 0)
  return held.waitable->is_ready(wait_) || held.entry->pending;
#else
  return held.waitable->is_ready(&wait_) || held.entry->pending;
#endif
}

void RankedExecutor::run(const Held & held)
{
  if (held.subscription) {
    execute_subscription(held.subscription);
  } else if (held.timer) {
#if RCLCPP_VERSION_GTE(28, 0, 0)
    if (auto data = held.timer->call()) {
      execute_timer(held.timer, data);
    }
#else
    if (held.timer->call()) {
      execute_timer(held.timer);
    }
#endif
  } else if (held.service) {
    execute_service(held.service);
  } else if (held.client) {
    execute_client(held.client);
  } else {
    held.entry->pending = false;
    std::shared_ptr<void> data = held.waitable->take_data();
    held.waitable->execute(data);
  }
}

void RankedExecutor::spin()
{
  if (spinning.exchange(true)) {
    throw std::runtime_error("spin() called while already spinning");
  }
  RCPPUTILS_SCOPE_EXIT(this->spinning.store(false); cancel_done(*this, 0););

  bool changed = true;
  std::vector<Held> held;
  while (rclcpp::ok(context_) && !cancelled(*this, 0)) {
    std::vector<NodeBase::SharedPtr> nodes;
    {
      std::lock_guard<std::mutex> lock(nodes_mutex_);
      changed |= std::exchange(nodes_changed_, false);
      for (const auto & weak : nodes_) {
        if (auto node = weak.lock()) {
          nodes.push_back(node);
        }
      }
    }
    if (changed) {
      collect(nodes);
    }

    size_t subscriptions = 0, timers = 0, services = 0, clients = 0, events = 0;
    size_t guards = 2 + nodes.size();
    bool pending = false;
    changed = false;
    held.clear();
    for (auto & e : entries_) {
      Held h;
      h.entry = &e;
      h.subscription = e.subscription.lock();
      h.timer = e.timer.lock();
      h.service = e.service.lock();
      h.client = e.client.lock();
      h.waitable = e.waitable.lock();
      if (h.waitable) {
        subscriptions += h.waitable->get_number_of_ready_subscriptions();
        guards += h.waitable->get_number_of_ready_guard_conditions();
        timers += h.waitable->get_number_of_ready_timers();
        clients += h.waitable->get_number_of_ready_clients();
        services += h.waitable->get_number_of_ready_services();
        events += h.waitable->get_number_of_ready_events();
        pending |= e.pending;
      } else if (h.subscription) {
        ++subscriptions;
      } else if (h.timer) {
        ++timers;
      } else if (h.service) {
        ++services;
      } else if (h.client) {
        ++clients;
      } else {
        // Destroyed. Found again on the next round.
        changed = true;
        continue;
      }
      held.push_back(std::move(h));
    }

    check(rcl_wait_set_clear(&wait_), "clear the wait set");
    check(
      rcl_wait_set_resize(&wait_, subscriptions, guards, timers, clients, services, events),
      "resize the wait set");
    const auto add_guard = [this](const rcl_guard_condition_t * g) {
      check(rcl_wait_set_add_guard_condition(&wait_, g, nullptr), "add a guard condition");
    };
    // The first ones, so that their places are known: the executor's own two,
    // then one for each node, which fires when it gains a callback.
    add_guard(&plain(interrupt_guard_condition_).get_rcl_guard_condition());
    add_guard(&plain(shutdown_guard_condition_).get_rcl_guard_condition());
    for (const auto & node : nodes) {
      add_guard(changes_of(*node));
    }
    for (auto & h : held) {
      if (h.subscription) {
        check(
          rcl_wait_set_add_subscription(
            &wait_, h.subscription->get_subscription_handle().get(), &h.index),
          "add a subscription");
      } else if (h.timer) {
        check(
          rcl_wait_set_add_timer(&wait_, h.timer->get_timer_handle().get(), &h.index),
          "add a timer");
      } else if (h.service) {
        check(
          rcl_wait_set_add_service(&wait_, h.service->get_service_handle().get(), &h.index),
          "add a service");
      } else if (h.client) {
        check(
          rcl_wait_set_add_client(&wait_, h.client->get_client_handle().get(), &h.index),
          "add a client");
      } else {
#if RCLCPP_VERSION_GTE(28, 0, 0)
        h.waitable->add_to_wait_set(wait_);
#else
        h.waitable->add_to_wait_set(&wait_);
#endif
      }
    }

    let_equals_run();
    set_alarm(held);
    const rcl_ret_t ret = rcl_wait(&wait_, pending || changed ? 0 : -1);
    if (ret == RCL_RET_TIMEOUT) {
      rcl_reset_error();
    } else {
      check(ret, "wait");
    }
    if (!rclcpp::ok(context_) || cancelled(*this, 0)) {
      break;
    }
    for (size_t i = 0; i < nodes.size(); ++i) {
      changed |= wait_.guard_conditions[2 + i] != nullptr;
    }

    const Held * next = nullptr;
    for (const auto & h : held) {
      if (is_ready(h)) {
        h.entry->pending = h.waitable != nullptr;
        if (next == nullptr || h.entry->rank > next->entry->rank) {
          next = &h;
        }
      }
    }
    if (next != nullptr) {
      run(*next);
    }
  }
}

std::shared_ptr<rclcpp::Executor> make_ranked_executor(const std::string & node)
{
  auto ranks = CallbackRanks::from_env();
  if (!ranks || !ranks->has_node(node)) {
    return nullptr;
  }
  return std::make_shared<RankedExecutor>(ranks);
}

}  // namespace play_launch_container
