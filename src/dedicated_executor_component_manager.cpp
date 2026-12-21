// Copyright 2026 play_launch contributors
// Licensed under the Apache License, Version 2.0

#include "play_launch_container/dedicated_executor_component_manager.hpp"

#include <chrono>
#include <utility>

#include "play_launch_container/ranked_executor.hpp"
#include "rclcpp/executors/multi_threaded_executor.hpp"
#include "rclcpp/executors/single_threaded_executor.hpp"

namespace play_launch_container
{

DedicatedExecutorComponentManager::DedicatedExecutorComponentManager(
  std::weak_ptr<rclcpp::Executor> executor, bool multi_threaded)
: ObservableComponentManager(std::move(executor)), multi_threaded_(multi_threaded)
{
}

DedicatedExecutorComponentManager::~DedicatedExecutorComponentManager()
{
  // As `ComponentManagerIsolated`: stop every component's executor before the
  // base destructor destroys the nodes they spin.
  if (node_wrappers_.size()) {
    for (auto & entry : executors_) {
      cancel(entry.second);
    }
    node_wrappers_.clear();
  }
}

void DedicatedExecutorComponentManager::add_node_to_executor(uint64_t node_id)
{
  DedicatedExecutor dedicated;
  const auto node = node_wrappers_[node_id].get_node_base_interface();
  std::shared_ptr<rclcpp::Executor> exec;
  if (multi_threaded_) {
    exec = std::make_shared<rclcpp::executors::MultiThreadedExecutor>();
  } else {
    exec = make_ranked_executor(node->get_fully_qualified_name());
    if (!exec) {
      exec = std::make_shared<rclcpp::executors::SingleThreadedExecutor>();
    }
  }
  exec->add_node(node);
  dedicated.executor = exec;
  dedicated.thread = std::thread([exec]() { exec->spin(); });
  executors_[node_id] = std::move(dedicated);
}

void DedicatedExecutorComponentManager::remove_node_from_executor(uint64_t node_id)
{
  auto it = executors_.find(node_id);
  if (it != executors_.end()) {
    cancel(it->second);
    executors_.erase(it);
  }
}

void DedicatedExecutorComponentManager::cancel(DedicatedExecutor & dedicated)
{
  while (!dedicated.executor->is_spinning()) {
    rclcpp::sleep_for(std::chrono::milliseconds(1));
  }
  dedicated.executor->cancel();
  dedicated.thread.join();
}

}  // namespace play_launch_container
