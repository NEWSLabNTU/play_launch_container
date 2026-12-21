// Copyright 2026 play_launch contributors
// Licensed under the Apache License, Version 2.0

#include <time.h>

#include <chrono>
#include <memory>
#include <string>
#include <vector>

#include "rcl_interfaces/msg/log.hpp"
#include "rclcpp/rclcpp.hpp"
#include "rclcpp_components/register_node_macro.hpp"

namespace play_launch_container
{

/// Test component for the order of callbacks. The worker takes one urgent
/// message and three kinds of bulk ones, which cost 8 ms of CPU time each, and
/// answers the urgent one on `/probe/done` with its stamp. The urgent
/// subscription is created last, which is last in rclcpp's own order. The
/// source sends them at rates whose phases drift.
class RankProbe : public rclcpp::Node
{
  using Message = rcl_interfaces::msg::Log;

public:
  explicit RankProbe(const rclcpp::NodeOptions & options) : Node("rank_probe", options)
  {
    const std::vector<std::pair<std::string, double>> bulk{
      {"/probe/bulk_a", 23.0}, {"/probe/bulk_b", 17.0}, {"/probe/bulk_c", 13.0}};
    if (declare_parameter("source", false)) {
      for (const auto & [topic, rate] : bulk) {
        send(topic, rate);
      }
      send("/probe/urgent", 47.0);
      return;
    }
    done_ = create_publisher<Message>("/probe/done", 10);
    for (const auto & [topic, rate] : bulk) {
      (void)rate;
      subscriptions_.push_back(
        create_subscription<Message>(topic, 10, [](Message::ConstSharedPtr) { burn_ms(8.0); }));
    }
    subscriptions_.push_back(
      create_subscription<Message>("/probe/urgent", 10, [this](Message::ConstSharedPtr m) {
        burn_ms(1.0);
        done_->publish(*m);
      }));
  }

private:
  static void burn_ms(double ms)
  {
    const auto used = [] {
      timespec t;
      clock_gettime(CLOCK_THREAD_CPUTIME_ID, &t);
      return t.tv_sec * 1.0e3 + t.tv_nsec / 1.0e6;
    };
    const double end = used() + ms;
    while (used() < end) {
    }
  }

  void send(const std::string & topic, double rate)
  {
    auto pub = create_publisher<Message>(topic, 10);
    timers_.push_back(create_wall_timer(std::chrono::duration<double>(1.0 / rate), [this, pub] {
      Message m;
      m.stamp = now();
      pub->publish(m);
    }));
  }

  rclcpp::Publisher<Message>::SharedPtr done_;
  std::vector<rclcpp::SubscriptionBase::SharedPtr> subscriptions_;
  std::vector<rclcpp::TimerBase::SharedPtr> timers_;
};

}  // namespace play_launch_container

RCLCPP_COMPONENTS_REGISTER_NODE(play_launch_container::RankProbe)
