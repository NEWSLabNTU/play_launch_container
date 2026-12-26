// Copyright 2026 play_launch developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include <chrono>
#include <cinttypes>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "play_launch_container/clone_isolated_component_manager.hpp"
#include "play_launch_container/clone_vm_component_manager.hpp"
#include "play_launch_container/control_channel.hpp"
#include "play_launch_container/dedicated_executor_component_manager.hpp"
#include "play_launch_container/observable_component_manager.hpp"
#include "play_launch_container/ranked_executor.hpp"
#include "rclcpp/rclcpp.hpp"

namespace play_launch_container
{

/// TEST-ONLY fault injection, off unless `PLAY_LAUNCH_DELAY_LOAD_SERVICE_MS`
/// is a positive number of milliseconds (play_launch #341). It delays the
/// creation of the component manager, and so of its `~/_container/load_node`
/// service, while the control channel's hello has already gone out.
///
/// It exists because play_launch waits for our live container's LoadNode
/// service on LIVENESS, not on `service_call_timeout` (#310), and the case
/// that rule is for, a container whose service DDS discovery has not found
/// yet, cannot be produced on demand by any legitimate input.
///
/// The wait is taken in slices and ends early when rclcpp shuts down (a
/// SIGINT or SIGTERM), so a container stopped while it waits exits as any
/// other would. Returns false when it ended that way.
///
/// Nothing in a normal run reads this; the supervisor never sets it.
bool delay_load_service_for_test()
{
  const char * env = std::getenv("PLAY_LAUNCH_DELAY_LOAD_SERVICE_MS");
  if (env == nullptr || *env == '\0') {
    return true;
  }
  char * end = nullptr;
  const int64_t ms = std::strtoll(env, &end, 10);
  if (end == env || *end != '\0' || ms <= 0) {
    std::fprintf(
      stderr, "component_container: ignoring PLAY_LAUNCH_DELAY_LOAD_SERVICE_MS='%s'\n", env);
    return true;
  }
  std::fprintf(
    stderr, "component_container: TEST-ONLY: LoadNode service delayed by %" PRId64 " ms\n", ms);
  const auto until = std::chrono::steady_clock::now() + std::chrono::milliseconds(ms);
  while (std::chrono::steady_clock::now() < until) {
    if (!rclcpp::ok()) {
      return false;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
  }
  return rclcpp::ok();
}

}  // namespace play_launch_container

int main(int argc, char * argv[])
{
  /// Observable component container with configurable executor and isolation.
  ///
  /// Usage:
  ///   component_container                              # single-threaded (default)
  ///   component_container --use_multi_threaded_executor # multi-threaded
  ///   component_container --isolated                   # fork+exec per-node
  ///   component_container --isolated --use_multi_threaded_executor
  ///   component_container --isolated --isolation-default thread
  ///                                                    # per composable: a
  ///                                                    # load naming
  ///                                                    # play_launch.boundary
  ///                                                    # :=process is forked,
  ///                                                    # the rest are threads
  ///   component_container --dedicated-executors        # an executor and a
  ///                                                    # thread per component,
  ///                                                    # as stock
  ///                                                    # component_container_isolated
  ///   component_container --clone-vm                   # EXPERIMENTAL, hidden:
  ///                                                    # clone(CLONE_VM) per-node
  // Phase 64: scan argv and answer play_launch BEFORE rclcpp::init.
  //
  // The hello is what tells the supervisor which transport its loads take, and
  // it holds its first load until the answer arrives. `rclcpp::init` performs
  // DDS setup, which under a 150-process startup is exactly the delay this
  // channel exists to route around, so the answer must not wait for it.
  bool use_multi_threaded = false;
  bool use_isolated = false;
  bool use_clone_vm = false;
  bool use_dedicated = false;
  // play_launch #49: with --isolated, the boundary of a composable whose load
  // names none (`play_launch.boundary`). `process` is what --isolated always
  // meant.
  bool default_process = true;
  for (int i = 1; i < argc; ++i) {
    const std::string arg(argv[i]);
    if (arg == "--use_multi_threaded_executor") {
      use_multi_threaded = true;
    } else if (arg == "--isolated") {
      use_isolated = true;
    } else if (arg == "--clone-vm") {
      use_clone_vm = true;
    } else if (arg == "--dedicated-executors") {
      use_dedicated = true;
    } else if (arg == "--isolation-default" && i + 1 < argc) {
      const std::string value(argv[++i]);
      if (value == "thread") {
        default_process = false;
      } else if (value != "process") {
        std::fprintf(
          stderr, "component_container: --isolation-default takes thread or process, not '%s'\n",
          value.c_str());
        return 2;
      }
    }
  }

  // Mutually exclusive: both claim add_node_to_executor, and a container that
  // silently picked one would be indistinguishable from the other in the logs.
  if (
    static_cast<int>(use_isolated) + static_cast<int>(use_clone_vm) +
      static_cast<int>(use_dedicated) >
    1) {
    std::fprintf(
      stderr,
      "component_container: --isolated, --clone-vm and --dedicated-executors are exclusive\n");
    return 2;
  }

  auto control = play_launch_container::ControlChannel::from_env();
  if (control) {
    // Only the isolated manager takes loads over the socket; see
    // ObservableComponentManager::accepts_socket_loads. clone-vm loads on the
    // executor like the observable manager does, so it answers false.
    control->send_hello(use_isolated);
  }

  rclcpp::init(argc, argv);

  // After init, because the answer depends on which rmw actually loaded, and
  // before any node exists, because the failure this catches is a segfault in
  // a child on its first message rather than an error anyone could act on.
  if (use_clone_vm) {
    std::string reason;
    const bool supported =
      play_launch_container::CloneVmComponentManager::rmw_is_supported(&reason);
    if (!supported) {
      std::fprintf(stderr, "component_container: --clone-vm refused: %s\n", reason.c_str());
      rclcpp::shutdown();
      return 3;
    }
    if (!reason.empty()) {
      std::fprintf(stderr, "component_container: --clone-vm warning: %s\n", reason.c_str());
    }
  }

  // TEST-ONLY: hold back the manager, and with it the LoadNode service.
  if (!play_launch_container::delay_load_service_for_test()) {
    rclcpp::shutdown();
    return 0;
  }

  // Create executor
  std::shared_ptr<rclcpp::Executor> exec;
  if (use_multi_threaded) {
    exec = std::make_shared<rclcpp::executors::MultiThreadedExecutor>();
  } else {
    // The composables run on this executor only here; the other managers give
    // each one its own, which asks for its node's ranks.
    if (!use_isolated && !use_clone_vm && !use_dedicated) {
      exec = play_launch_container::make_ranked_executor();
    }
    if (!exec) {
      exec = std::make_shared<rclcpp::executors::SingleThreadedExecutor>();
    }
  }

  // Create manager (CloneIsolated inherits from Observable)
  std::shared_ptr<play_launch_container::ObservableComponentManager> node;
  if (use_isolated) {
    // A composable loaded as a thread (play_launch #49) runs on `exec`: a
    // MultiThreadedExecutor when the launch file's container was
    // component_container_mt (--use_multi_threaded_executor), else a
    // SingleThreadedExecutor. The fork+exec path's workers, reader and
    // child monitor are threads of their own, so a process sibling's
    // construction never runs on it.
    node = std::make_shared<play_launch_container::CloneIsolatedComponentManager>(
      exec, use_multi_threaded, default_process);
  } else if (use_clone_vm) {
    // Every clone child spins its own SingleThreadedExecutor regardless of
    // use_multi_threaded: the container's executor choice governs the manager's
    // own services, not the children.
    node = std::make_shared<play_launch_container::CloneVmComponentManager>(exec);
  } else if (use_dedicated) {
    // play_launch #0082: stock component_container_isolated's executor model.
    // use_multi_threaded makes each COMPONENT's executor multi-threaded, as
    // stock does; the manager's own services stay on `exec`.
    node = std::make_shared<play_launch_container::DedicatedExecutorComponentManager>(
      exec, use_multi_threaded);
  } else {
    node = std::make_shared<play_launch_container::ObservableComponentManager>(exec);
  }

  // Hand the manager the channel. Loads sent between the hello and this point
  // were queued by the channel and are replayed here, so the supervisor never
  // has to wait for the manager to exist before asking.
  node->set_control_channel(control);

  // Handle thread_num parameter for MT mode
  if (use_multi_threaded && node->has_parameter("thread_num")) {
    const auto thread_num = node->get_parameter("thread_num").as_int();
    exec = std::make_shared<rclcpp::executors::MultiThreadedExecutor>(
      rclcpp::ExecutorOptions{}, thread_num);
    node->set_executor(exec);
  }

  exec->add_node(node);
  exec->spin();

  // Explicit cleanup order: remove the manager from the parent executor,
  // destroy it (which kills any isolated child processes), then shutdown.
  // Without this, auto-destruction order can trigger "Node needs to be
  // associated with an executor" during rclcpp::shutdown().
  exec->remove_node(node);
  node.reset();
  rclcpp::shutdown();
}
