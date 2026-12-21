// Copyright 2026 play_launch contributors
// Licensed under the Apache License, Version 2.0

#include <gtest/gtest.h>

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

using play_launch_container::CallbackRanks;
using play_launch_container::RankedExecutor;
using Message = rcl_interfaces::msg::Parameter;
using namespace std::chrono_literals;  // NOLINT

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
