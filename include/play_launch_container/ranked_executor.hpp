// Copyright 2026 play_launch contributors
// Licensed under the Apache License, Version 2.0

#ifndef PLAY_LAUNCH_CONTAINER__RANKED_EXECUTOR_HPP_
#define PLAY_LAUNCH_CONTAINER__RANKED_EXECUTOR_HPP_

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <tuple>
#include <type_traits>
#include <vector>

#include "rcl/wait.h"
#include "rclcpp/rclcpp.hpp"

namespace play_launch_container
{

/// The order of callbacks, from the file play_launch names in
/// `PLAY_LAUNCH_CALLBACK_RANKS`. One callback per line, tab-separated: node
/// FQN, `topic`, `timer` or `service`, the topic or service name or the
/// timer's period in ns, and the rank. A larger rank is more urgent.
class CallbackRanks
{
public:
  static constexpr const char * kEnv = "PLAY_LAUNCH_CALLBACK_RANKS";
  /// A callback the file does not name comes after every one it does.
  static constexpr int64_t kUnranked = -1;

  /// Null when the variable is not set. Throws when its file cannot be read.
  static std::shared_ptr<const CallbackRanks> from_env();
  static CallbackRanks parse(const std::string & text);

  bool has_node(const std::string & node) const;
  int64_t of_topic(const std::string & node, const std::string & topic) const;
  int64_t of_service(const std::string & node, const std::string & service) const;
  /// A contract states a rate, whose period need not be a whole number of ns.
  int64_t of_timer(const std::string & node, int64_t period_ns) const;

  struct Named
  {
    std::string kind;
    std::string name;
  };
  std::vector<Named> of_node(const std::string & node) const;

private:
  int64_t find(const std::string & node, const char * kind, const std::string & name) const;

  std::map<std::tuple<std::string, std::string, std::string>, int64_t> ranks_;
};

/// How this distribution's `rclcpp::Executor` takes a node: by value, or by
/// reference since Lyrical.
template <typename Executor, typename = void>
struct NodeArgument
{
  using type = rclcpp::node_interfaces::NodeBaseInterface::SharedPtr;
};
template <typename Executor>
struct NodeArgument<
  Executor, std::void_t<decltype(static_cast<void (Executor::*)(
                                   const rclcpp::node_interfaces::NodeBaseInterface::SharedPtr &,
                                   bool)>(&Executor::add_node))>>
{
  using type = const rclcpp::node_interfaces::NodeBaseInterface::SharedPtr &;
};

/// Calls a function at a point in time, from a thread of its own (play_launch
/// #344).
///
/// `rcl_wait` reads the clock and sleeps for the time left until the next
/// timer. A more urgent thread that runs in between makes the timer late by as
/// long as it runs. An alarm set before that rings on time whatever runs, so
/// the sleep that began too late ends at once.
class Alarm
{
public:
  explicit Alarm(std::function<void()> ring);
  ~Alarm();
  Alarm(const Alarm &) = delete;
  Alarm & operator=(const Alarm &) = delete;

  /// Ring once at `at`, in ns of the monotonic clock, and not at the time set
  /// before. 0: not at all.
  void set(int64_t at);

  /// How often it rang, and the most CPU time one ring took, in ns.
  int64_t rings() const { return rings_; }
  int64_t longest_ns() const { return longest_ns_; }

private:
  void run();

  std::function<void()> ring_;
  int fd_ = -1;
  std::atomic<bool> done_{false};
  std::atomic<int64_t> rings_{0};
  std::atomic<int64_t> longest_ns_{0};
  std::thread thread_;
};

/// A single-threaded executor that runs the most urgent ready callback, and
/// looks again after each one. rclcpp's own takes every ready callback, then
/// runs them by type and order of creation; what becomes ready meanwhile waits
/// for all of them.
///
/// So a callback waits for at most one that is less urgent: the one already
/// running. Equal ranks run in order of creation.
///
/// The runs of one callback start in the order they were released: a timer has
/// at most one waiting, and a subscription takes its oldest message.
///
/// It waits through rcl rather than rclcpp's wait set, whose interface differs
/// between ROS distributions, and an `Alarm` ends the wait at the next timer.
class RankedExecutor : public rclcpp::Executor
{
public:
  explicit RankedExecutor(
    std::shared_ptr<const CallbackRanks> ranks,
    const rclcpp::ExecutorOptions & options = rclcpp::ExecutorOptions());
  ~RankedExecutor() override;

  using rclcpp::Executor::add_node;
  using rclcpp::Executor::remove_node;
  using Node = NodeArgument<rclcpp::Executor>::type;
  void add_node(Node node, bool notify = true) override;
  void remove_node(Node node, bool notify = true) override;
  void spin() override;

private:
  struct Entry
  {
    int64_t rank = CallbackRanks::kUnranked;
    rclcpp::SubscriptionBase::WeakPtr subscription;
    rclcpp::TimerBase::WeakPtr timer;
    rclcpp::ServiceBase::WeakPtr service;
    rclcpp::ClientBase::WeakPtr client;
    rclcpp::Waitable::WeakPtr waitable;
    /// Seen ready and not run yet. Its guard condition may be spent.
    bool pending = false;
  };
  /// An entry held for one round, and where rcl has it.
  struct Held
  {
    Entry * entry;
    rclcpp::SubscriptionBase::SharedPtr subscription;
    rclcpp::TimerBase::SharedPtr timer;
    rclcpp::ServiceBase::SharedPtr service;
    rclcpp::ClientBase::SharedPtr client;
    rclcpp::Waitable::SharedPtr waitable;
    size_t index = 0;
  };

  /// `cancel()` clears `spinning`, or in newer distributions sets a flag of its
  /// own, which the cancelled spin takes back.
  template <typename Self>
  static auto cancelled(Self & self, int) -> decltype(self.cancel_requested_.load())
  {
    return self.cancel_requested_.load();
  }
  template <typename Self>
  static bool cancelled(Self & self, int64_t)
  {
    return !self.spinning.load();
  }
  template <typename Self>
  static auto cancel_done(Self & self, int) -> decltype(self.cancel_requested_.store(false))
  {
    self.cancel_requested_.store(false);
  }
  template <typename Self>
  static void cancel_done(Self &, int64_t)
  {
  }

  void collect(const std::vector<rclcpp::node_interfaces::NodeBaseInterface::SharedPtr> & nodes);
  void report(const rclcpp::node_interfaces::NodeBaseInterface & node, size_t from);
  void set_alarm(const std::vector<Held> & held);
  bool is_ready(const Held & held);
  void run(const Held & held);

  std::shared_ptr<const CallbackRanks> ranks_;
  std::mutex nodes_mutex_;
  std::vector<rclcpp::node_interfaces::NodeBaseInterface::WeakPtr> nodes_;
  bool nodes_changed_ = false;
  std::vector<Entry> entries_;
  std::vector<std::string> reported_;
  rcl_wait_set_t wait_ = rcl_get_zero_initialized_wait_set();
  /// Last, so that it ends before what it rings.
  std::unique_ptr<Alarm> alarm_;
};

/// `RankedExecutor` when play_launch ranked callbacks of `node`, or of any node
/// when it is empty; else null.
std::shared_ptr<rclcpp::Executor> make_ranked_executor(const std::string & node = "");

}  // namespace play_launch_container

#endif  // PLAY_LAUNCH_CONTAINER__RANKED_EXECUTOR_HPP_
