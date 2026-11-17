// Copyright 2026 play_launch contributors
// Licensed under the Apache License, Version 2.0

#ifndef PLAY_LAUNCH_CONTAINER__DEDICATED_EXECUTOR_COMPONENT_MANAGER_HPP_
#define PLAY_LAUNCH_CONTAINER__DEDICATED_EXECUTOR_COMPONENT_MANAGER_HPP_

#include <memory>
#include <string>
#include <thread>
#include <unordered_map>

#include "play_launch_container/observable_component_manager.hpp"

namespace play_launch_container
{

/// The observable manager with stock `component_container_isolated`'s
/// executor model: each component gets an executor and a thread of its own,
/// multi-threaded when the container was started with
/// `--use_multi_threaded_executor`.
///
/// The executor part is `rclcpp_components::ComponentManagerIsolated`'s, which
/// cannot be reused as a base: it derives from `ComponentManager`, and the
/// event publishing lives in `ObservableComponentManager`. Without this, a
/// `component_container_isolated` replaced under `--container-mode
/// observable` ran every component on the manager's one executor thread
/// (play_launch #0082).
class DedicatedExecutorComponentManager : public ObservableComponentManager
{
public:
  DedicatedExecutorComponentManager(
    std::weak_ptr<rclcpp::Executor> executor, bool multi_threaded);

  ~DedicatedExecutorComponentManager() override;

protected:
  void add_node_to_executor(uint64_t node_id) override;
  void remove_node_from_executor(uint64_t node_id) override;

private:
  struct DedicatedExecutor
  {
    std::shared_ptr<rclcpp::Executor> executor;
    std::thread thread;
  };

  /// Stop a spinning executor and join its thread, as stock does: `cancel()`
  /// has no effect on an executor that has not started spinning yet.
  static void cancel(DedicatedExecutor & dedicated);

  bool multi_threaded_;
  std::unordered_map<uint64_t, DedicatedExecutor> executors_;
};

}  // namespace play_launch_container

#endif  // PLAY_LAUNCH_CONTAINER__DEDICATED_EXECUTOR_COMPONENT_MANAGER_HPP_
