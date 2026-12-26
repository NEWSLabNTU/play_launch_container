// Copyright 2026 play_launch contributors
// Licensed under the Apache License, Version 2.0

#include <dlfcn.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <functional>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "play_launch_container/ranked_executor.hpp"
#include "rcl_interfaces/msg/parameter.hpp"
#include "rcl_interfaces/srv/list_parameters.hpp"

using play_launch_container::Alarm;
using play_launch_container::CallbackRanks;
using play_launch_container::RankedExecutor;
using Message = rcl_interfaces::msg::Parameter;
using namespace std::chrono_literals;  // NOLINT

// How long a thread that is about to sleep is held up, after `rcl_wait` has
// computed for how long: what a more urgent thread does to it. rcl finds this
// definition before the middleware's.
static std::atomic<int64_t> held_up_ns{0};
extern "C" rmw_ret_t rmw_wait(
  rmw_subscriptions_t * subscriptions, rmw_guard_conditions_t * guards, rmw_services_t * services,
  rmw_clients_t * clients, rmw_events_t * events, rmw_wait_set_t * set, const rmw_time_t * timeout)
{
  static const auto real = reinterpret_cast<decltype(&rmw_wait)>(dlsym(RTLD_NEXT, "rmw_wait"));
  if (held_up_ns > 0 && timeout != nullptr && timeout->sec + timeout->nsec > 0) {
    std::this_thread::sleep_for(std::chrono::nanoseconds(held_up_ns));
  }
  return real(subscriptions, guards, services, clients, events, set, timeout);
}

class Ranked : public ::testing::Test
{
protected:
  static void SetUpTestSuite() { rclcpp::init(0, nullptr); }
  static void TearDownTestSuite() { rclcpp::shutdown(); }

  static std::shared_ptr<const CallbackRanks> ranks(const std::string & text)
  {
    return std::make_shared<const CallbackRanks>(CallbackRanks::parse(text));
  }

  static bool eventually(const std::function<bool()> & done)
  {
    for (int i = 0; i < 500 && !done(); ++i) {
      std::this_thread::sleep_for(10ms);
    }
    return done();
  }

  static bool matched(const std::vector<rclcpp::Publisher<Message>::SharedPtr> & pubs)
  {
    return eventually([&] {
      for (const auto & p : pubs) {
        if (p->get_subscription_count() == 0) {
          return false;
        }
      }
      return true;
    });
  }
};

TEST_F(Ranked, a_bad_line_is_refused_and_a_period_matches_its_rate)
{
  EXPECT_THROW(CallbackRanks::parse("/a\ttopic\t/x\n"), std::runtime_error);
  EXPECT_THROW(CallbackRanks::parse("/a\taction\t/x\t1\n"), std::runtime_error);
  const auto r = CallbackRanks::parse("/a\ttimer\t33333333\t4\n/a\ttopic\t/x\t2\n");
  EXPECT_EQ(r.of_timer("/a", 33333000), 4);
  EXPECT_EQ(r.of_timer("/a", 34000000), CallbackRanks::kUnranked);
  EXPECT_EQ(r.of_topic("/a", "/x"), 2);
  EXPECT_EQ(r.of_topic("/b", "/x"), CallbackRanks::kUnranked);
  EXPECT_TRUE(r.has_node("/a") && !r.has_node("/b"));
}

// While the first callback runs, both a less and a more urgent message arrive,
// and then, while the more urgent one runs, another of the same.
static std::vector<std::string> order(rclcpp::Executor & exec, bool intra_process)
{
  auto options = rclcpp::NodeOptions().use_intra_process_comms(intra_process);
  auto node = std::make_shared<rclcpp::Node>("order", options);
  std::vector<std::string> ran;
  std::vector<rclcpp::Publisher<Message>::SharedPtr> pubs;
  for (const char * topic : {"/start", "/low", "/high"}) {
    pubs.push_back(node->create_publisher<Message>(topic, 10));
  }
  const auto send = [&](size_t i) { pubs[i]->publish(std::make_unique<Message>()); };
  int high = 0;
  auto start = node->create_subscription<Message>("/start", 10, [&](Message::UniquePtr) {
    ran.push_back("start");
    send(1);
    send(1);
    send(2);
    std::this_thread::sleep_for(50ms);
  });
  auto low = node->create_subscription<Message>("/low", 10, [&](Message::UniquePtr) {
    ran.push_back("low");
    if (ran.size() >= 5) {
      exec.cancel();
    }
  });
  auto top = node->create_subscription<Message>("/high", 10, [&](Message::UniquePtr) {
    ran.push_back("high");
    if (++high == 1) {
      send(2);
      std::this_thread::sleep_for(50ms);
    }
  });
  exec.add_node(node);
  for (int i = 0; i < 500; ++i) {
    bool all = true;
    for (const auto & p : pubs) {
      all &= p->get_subscription_count() + p->get_intra_process_subscription_count() > 0;
    }
    if (all) {
      break;
    }
    std::this_thread::sleep_for(10ms);
  }
  send(0);
  std::thread stop([&] {
    for (int i = 0; i < 300 && ran.size() < 5; ++i) {
      std::this_thread::sleep_for(10ms);
    }
    exec.cancel();
  });
  exec.spin();
  stop.join();
  exec.remove_node(node);
  return ran;
}

static const char kOrder[] = "/order\ttopic\t/high\t9\n/order\ttopic\t/low\t2\n";

TEST_F(Ranked, the_most_urgent_ready_callback_is_next)
{
  RankedExecutor exec(ranks(kOrder));
  const std::vector<std::string> want{"start", "high", "high", "low", "low"};
  EXPECT_EQ(order(exec, false), want);
}

TEST_F(Ranked, messages_within_the_process_follow_the_ranks_too)
{
  RankedExecutor exec(ranks(kOrder));
  const std::vector<std::string> want{"start", "high", "high", "low", "low"};
  EXPECT_EQ(order(exec, true), want);
}

// The control. Which of the two comes first differs between distributions, but
// the second /high always waits for the next round.
TEST_F(Ranked, stock_does_not)
{
  rclcpp::executors::SingleThreadedExecutor exec;
  const auto ran = order(exec, false);
  ASSERT_EQ(ran.size(), 5u);
  const std::vector<std::string> ranked{"start", "high", "high", "low", "low"};
  EXPECT_NE(ran, ranked);
}

// play_launch #344. How late a 100 ms timer mostly starts when its executor is
// held up for 60 ms on its way to sleep each time.
static std::chrono::nanoseconds mostly_late(rclcpp::Executor & exec)
{
  // The node's own parameter events would be there as it starts, and each ends a
  // wait before the timer does.
  auto node = std::make_shared<rclcpp::Node>(
    "held_up", rclcpp::NodeOptions().start_parameter_event_publisher(false));
  std::vector<std::chrono::steady_clock::time_point> at;
  auto timer = node->create_wall_timer(100ms, [&] {
    at.push_back(std::chrono::steady_clock::now());
    if (at.size() == 6) {
      exec.cancel();
    }
  });
  const auto from = std::chrono::steady_clock::now();
  exec.add_node(node);
  held_up_ns = std::chrono::nanoseconds(60ms).count();
  exec.spin();
  held_up_ns = 0;
  exec.remove_node(node);
  std::vector<std::chrono::nanoseconds> late;
  for (const auto & a : at) {
    late.push_back((a - from) % 100ms);
  }
  std::sort(late.begin(), late.end());
  return late.at(late.size() / 2);
}

TEST_F(Ranked, a_timer_is_on_time_when_its_executor_was_held_up_before_its_sleep)
{
  RankedExecutor exec(ranks("/held_up\ttimer\t100000000\t1\n"));
  EXPECT_LT(mostly_late(exec), 30ms);
}

// The control: rclcpp sleeps for the time that was left before.
TEST_F(Ranked, stock_is_late_by_as_much)
{
  rclcpp::executors::SingleThreadedExecutor exec;
  EXPECT_GT(mostly_late(exec), 50ms);
}

// Each round would end at once if the alarm took a clock that stands still for
// the one that runs.
TEST_F(Ranked, a_timer_on_simulated_time_does_not_keep_it_awake)
{
  RankedExecutor exec(ranks("/simulated\ttimer\t1000\t1\n"));
  auto node = std::make_shared<rclcpp::Node>("simulated");
  auto clock = node->get_clock();
  ASSERT_EQ(rcl_enable_ros_time_override(clock->get_clock_handle()), RCL_RET_OK);
  int ran = 0;
  auto timer = rclcpp::create_timer(node, clock, 1us, [&] { ++ran; });
  exec.add_node(node);
  timespec cpu{};
  std::thread spin([&] {
    exec.spin();
    clock_gettime(CLOCK_THREAD_CPUTIME_ID, &cpu);
  });
  std::this_thread::sleep_for(500ms);
  exec.cancel();
  spin.join();
  EXPECT_EQ(ran, 0);
  EXPECT_LT(cpu.tv_sec * 1000 + cpu.tv_nsec / 1000000, 100);
  exec.remove_node(node);
}

TEST_F(Ranked, an_alarm_rings_once_at_the_last_time_set)
{
  std::atomic<int> rings{0};
  const auto in = [](std::chrono::nanoseconds t) {
    return (std::chrono::steady_clock::now().time_since_epoch() + t).count();
  };
  Alarm alarm([&] { ++rings; });
  alarm.set(in(50ms));
  alarm.set(in(150ms));
  std::this_thread::sleep_for(100ms);
  EXPECT_EQ(rings, 0);
  EXPECT_TRUE(eventually([&] { return rings == 1; }));
  EXPECT_EQ(alarm.rings(), 1);
  EXPECT_GT(alarm.longest_ns(), 0);
  alarm.set(in(20ms));
  alarm.set(0);
  std::this_thread::sleep_for(60ms);
  EXPECT_EQ(rings, 1);
}

// The response-time analysis counts the runs of a callback in this order.
static void in_the_order_sent(rclcpp::Executor & exec, bool intra_process)
{
  auto options = rclcpp::NodeOptions().use_intra_process_comms(intra_process);
  auto node = std::make_shared<rclcpp::Node>("order", options);
  auto pub = node->create_publisher<Message>("/high", 30);
  std::vector<std::string> took;
  auto sub = node->create_subscription<Message>("/high", 30, [&](Message::UniquePtr m) {
    took.push_back(m->name);
    if (took.size() == 1) {
      // The rest arrives while this one runs.
      for (int i = 1; i < 20; ++i) {
        auto next = std::make_unique<Message>();
        next->name = std::to_string(i);
        pub->publish(std::move(next));
      }
      std::this_thread::sleep_for(50ms);
    } else if (took.size() == 20) {
      exec.cancel();
    }
  });
  exec.add_node(node);
  for (int i = 0; i < 500 && pub->get_subscription_count() == 0; ++i) {
    std::this_thread::sleep_for(10ms);
  }
  auto first = std::make_unique<Message>();
  first->name = "0";
  pub->publish(std::move(first));
  std::atomic<bool> done{false};
  std::thread stop([&] {
    for (int i = 0; i < 300 && !done; ++i) {
      std::this_thread::sleep_for(10ms);
    }
    exec.cancel();
  });
  exec.spin();
  done = true;
  stop.join();
  exec.remove_node(node);
  ASSERT_EQ(took.size(), 20u);
  for (int i = 0; i < 20; ++i) {
    EXPECT_EQ(took[i], std::to_string(i));
  }
}

TEST_F(Ranked, the_runs_of_a_subscription_start_in_the_order_sent)
{
  RankedExecutor exec(ranks(kOrder));
  in_the_order_sent(exec, false);
  RankedExecutor local(ranks(kOrder));
  in_the_order_sent(local, true);
}

TEST_F(Ranked, what_is_created_while_it_waits_runs)
{
  RankedExecutor exec(ranks("/late\ttopic\t/late\t1\n"));
  auto node = std::make_shared<rclcpp::Node>("late");
  exec.add_node(node);
  std::thread spin([&] { exec.spin(); });
  std::this_thread::sleep_for(100ms);
  std::atomic<int> messages{0}, ticks{0}, other{0};
  auto sub =
    node->create_subscription<Message>("/late", 10, [&](Message::UniquePtr) { ++messages; });
  auto pub = node->create_publisher<Message>("/late", 10);
  auto timer = node->create_wall_timer(10ms, [&] { ++ticks; });
  EXPECT_TRUE(matched({pub}));
  pub->publish(Message());
  EXPECT_TRUE(eventually([&] { return messages == 1 && ticks >= 3; }));
  // A second node, and one taken away.
  auto second = std::make_shared<rclcpp::Node>("second");
  auto its = second->create_wall_timer(10ms, [&] { ++other; });
  exec.add_node(second);
  EXPECT_TRUE(eventually([&] { return other >= 3; }));
  timer.reset();
  exec.remove_node(second);
  std::this_thread::sleep_for(50ms);
  const int before = other;
  const int ticked = ticks;
  std::this_thread::sleep_for(100ms);
  EXPECT_EQ(other, before);
  EXPECT_EQ(ticks, ticked);
  exec.cancel();
  spin.join();
}

TEST_F(Ranked, services_and_clients_are_answered)
{
  using List = rcl_interfaces::srv::ListParameters;
  RankedExecutor exec(ranks("/server\tservice\t/ask\t1\n"));
  auto node = std::make_shared<rclcpp::Node>("server");
  auto service =
    node->create_service<List>("/ask", [](List::Request::SharedPtr, List::Response::SharedPtr r) {
      r->result.names.push_back("yes");
    });
  auto client = node->create_client<List>("/ask");
  exec.add_node(node);
  std::thread spin([&] { exec.spin(); });
  ASSERT_TRUE(client->wait_for_service(5s));
  auto answer = client->async_send_request(std::make_shared<List::Request>());
  ASSERT_EQ(answer.wait_for(5s), std::future_status::ready);
  EXPECT_EQ(answer.get()->result.names.at(0), "yes");
  exec.cancel();
  spin.join();
}
