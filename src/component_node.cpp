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

/// Standalone binary that loads and spins a single composable node.
///
/// Usage:
///   component_node \
///     --package composition --plugin composition::Talker \
///     --ready-fd 5 [--use-multi-threaded-executor] \
///     --ros-args -r __node:=talker -r __ns:=/ --params-file /tmp/params.yaml
///
/// The parent (CloneIsolatedComponentManager) forks and execs this binary for
/// each composable node.  The child writes "OK <full_node_name>\n" to the
/// ready-fd pipe on success, or "ERR <message>\n" on failure, then closes
/// the pipe and spins the executor until SIGTERM.

#include <unistd.h>

#include <algorithm>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <memory>
#include <sstream>
#include <string>
#include <vector>

#include "class_loader/class_loader.hpp"
#include "play_launch_container/ranked_executor.hpp"
#include "rclcpp/rclcpp.hpp"
#include "rclcpp_components/node_factory.hpp"

static void write_ready(int fd, const std::string & msg)
{
  std::string line = msg + "\n";
  size_t written = 0;
  while (written < line.size()) {
    auto n = write(fd, line.data() + written, line.size() - written);
    if (n <= 0) {
      break;
    }
    written += static_cast<size_t>(n);
  }
  close(fd);
}

// Look up an ament index resource: the first prefix on AMENT_PREFIX_PATH
// holding share/ament_index/resource_index/<type>/<name>. Done by hand
// because ament_index_cpp's API is not stable across distributions: Rolling
// changed get_resource to return a struct and renamed get_search_paths.
static bool find_resource(
  const std::string & type, const std::string & name, std::string & content, std::string & prefix)
{
  const char * env = std::getenv("AMENT_PREFIX_PATH");
  std::istringstream paths(env ? env : "");
  std::string search_path;
  while (std::getline(paths, search_path, ':')) {
    if (search_path.empty()) {
      continue;
    }
    std::ifstream file(search_path + "/share/ament_index/resource_index/" + type + "/" + name);
    if (!file) {
      continue;
    }
    std::ostringstream buffer;
    buffer << file.rdbuf();
    content = buffer.str();
    prefix = search_path;
    return true;
  }
  return false;
}

int main(int argc, char * argv[])
{
  // Parse our custom args (before --ros-args).  Everything after --ros-args
  // is passed to rclcpp::init().
  std::string package_name;
  std::string plugin_name;
  int ready_fd = -1;
  bool use_multi_threaded = false;
  // Upstream `ComponentManager::create_node_options` defaults to
  // `use_global_arguments(false)` and only sets it true when a composable's
  // `forward_global_arguments` extra argument says so. Same default here.
  bool forward_global_arguments = false;
  // 0 = size the pool from the node's callback groups (see below).
  size_t executor_threads = 0;

  int ros_args_start = argc;  // index of --ros-args in argv
  for (int i = 1; i < argc; ++i) {
    std::string arg = argv[i];
    if (arg == "--ros-args") {
      ros_args_start = i;
      break;
    }
    if (arg == "--package" && i + 1 < argc) {
      package_name = argv[++i];
    } else if (arg == "--plugin" && i + 1 < argc) {
      plugin_name = argv[++i];
    } else if (arg == "--ready-fd" && i + 1 < argc) {
      ready_fd = std::atoi(argv[++i]);
    } else if (arg == "--use-multi-threaded-executor") {
      use_multi_threaded = true;
    } else if (arg == "--forward-global-arguments") {
      forward_global_arguments = true;
    } else if (arg == "--executor-threads" && i + 1 < argc) {
      executor_threads = static_cast<size_t>(std::atoi(argv[++i]));
    }
  }

  if (package_name.empty() || plugin_name.empty()) {
    const char * msg = "component_node: --package and --plugin are required\n";
    if (write(STDERR_FILENO, msg, std::strlen(msg)) < 0) {
      // Suppress warn_unused_result; best-effort write before exit
    }
    if (ready_fd >= 0) {
      write_ready(ready_fd, "ERR --package and --plugin are required");
    }
    return 1;
  }

  // Build argc/argv for rclcpp::init from --ros-args onward
  // We include argv[0] (program name) plus everything from --ros-args
  int ros_argc = 1 + (argc - ros_args_start);
  std::vector<char *> ros_argv;
  ros_argv.push_back(argv[0]);
  for (int i = ros_args_start; i < argc; ++i) {
    ros_argv.push_back(argv[i]);
  }

  rclcpp::init(ros_argc, ros_argv.data());

  // Find the plugin shared library via ament index
  std::string content;
  std::string prefix;
  if (!find_resource("rclcpp_components", package_name, content, prefix)) {
    std::string err = "No rclcpp_components index for package '" + package_name + "'";
    if (ready_fd >= 0) {
      write_ready(ready_fd, "ERR " + err);
    }
    rclcpp::shutdown();
    return 1;
  }

  // Parse ament resource lines: "plugin::Name;lib/libfoo.so\n..."
  // Format: class_name;relative_library_path  (class_name is BEFORE semicolon)
  std::string library_path;
  std::istringstream stream(content);
  std::string line;
  while (std::getline(stream, line)) {
    auto sep = line.find(';');
    if (sep == std::string::npos) {
      continue;
    }
    std::string registered_plugin = line.substr(0, sep);
    std::string lib_rel = line.substr(sep + 1);
    // Trim trailing whitespace/newline
    while (!lib_rel.empty() &&
           (lib_rel.back() == '\n' || lib_rel.back() == '\r' || lib_rel.back() == ' ')) {
      lib_rel.pop_back();
    }
    if (registered_plugin == plugin_name) {
      library_path = prefix + "/" + lib_rel;
      break;
    }
  }

  if (library_path.empty()) {
    std::string err = "Plugin '" + plugin_name + "' not found in package '" + package_name + "'";
    if (ready_fd >= 0) {
      write_ready(ready_fd, "ERR " + err);
    }
    rclcpp::shutdown();
    return 1;
  }

  // Load the plugin library and create the node
  try {
    class_loader::ClassLoader loader(library_path);
    auto classes = loader.getAvailableClasses<rclcpp_components::NodeFactory>();

    // Match by bare name or template-wrapped name (same logic as
    // rclcpp_components::ComponentManager::create_component_factory)
    std::string wrapped_name = "rclcpp_components::NodeFactoryTemplate<" + plugin_name + ">";
    std::shared_ptr<rclcpp_components::NodeFactory> factory;
    for (const auto & cls : classes) {
      if (cls == plugin_name || cls == wrapped_name) {
        factory = loader.createInstance<rclcpp_components::NodeFactory>(cls);
        break;
      }
    }

    if (!factory) {
      std::string err = "Failed to create NodeFactory for '" + plugin_name + "'";
      if (ready_fd >= 0) {
        write_ready(ready_fd, "ERR " + err);
      }
      rclcpp::shutdown();
      return 1;
    }

    // rclcpp::init() already parsed --ros-args (remappings, params-file)
    // so NodeOptions() picks them up via default context
    // Mirror upstream `ComponentManager::create_node_options`.
    //
    // Upstream hands a composable its identity through
    // `NodeOptions::arguments()` and sets `use_global_arguments(false)`, so the
    // node reads its own `__node`/`__ns`/params and NOT whatever the container
    // process was started with. This binary used to rely on the opposite —
    // `use_global_arguments(true)`, with the identity arriving through the
    // process's global arguments — which works only because those globals are
    // the composable's own, and which left `forward_global_arguments`
    // meaningless.
    //
    // Passing the same `--ros-args` explicitly makes the node's identity
    // independent of the global-argument setting, so that setting becomes a
    // real choice rather than a load-bearing constant.
    std::vector<std::string> node_arguments;
    node_arguments.reserve(static_cast<size_t>(argc - ros_args_start) + 1);
    for (int i = ros_args_start; i < argc; ++i) {
      node_arguments.emplace_back(argv[i]);
    }

    // Intra-process comms is deliberately NOT enabled here, and there is no
    // flag to enable it. This process hosts exactly one node — a single
    // `--plugin`, one `create_node_instance`, one `add_node` — so there can
    // never be a local subscriber for the intra-process path to match. rclcpp
    // would build the IntraProcessManager machinery and check it on every
    // publish, always finding nothing.
    //
    // It still WORKS where it can: in `stock` and `observable` the composables
    // are threads sharing one container process, and upstream reads
    // `use_intra_process_comms` out of the LoadNode request itself. Nothing in
    // this binary is involved in that path.
    rclcpp::NodeOptions options;
    if (!node_arguments.empty()) {
      options.arguments(node_arguments);
    }
    options.use_global_arguments(forward_global_arguments);
    auto wrapper = factory->create_node_instance(options);
    auto node_base = wrapper.get_node_base_interface();
    std::string full_name = node_base->get_fully_qualified_name();

    // Signal success to parent
    if (ready_fd >= 0) {
      write_ready(ready_fd, "OK " + full_name);
    }

    // Spin until SIGTERM.
    //
    // `--use-multi-threaded-executor` comes from the CONTAINER, which got it
    // because the launch file asked for `component_container_mt`. There it
    // means "the executor shared by this container's N composables should be
    // multi-threaded". Here there is no sharing: a fork+exec'd child hosts
    // exactly ONE node, and `MultiThreadedExecutor`'s default pool is
    // `std::thread::hardware_concurrency()` — so each child inherited a pool
    // sized for a crowd it does not have. Measured on a 12-core board: 22
    // threads per child against 11, for six talker/listener composables.
    //
    // Dropping the multi-threaded executor instead would be wrong. A single
    // node can legitimately need one: a Reentrant callback group, or a node
    // that calls a service from inside a callback, DEADLOCKS on a
    // SingleThreadedExecutor. The policy is right; only the size was wrong.
    //
    // The bound is exact rather than a heuristic. A MutuallyExclusive group
    // admits one callback at a time, so a pool larger than the number of such
    // groups has threads that can never be handed work. A Reentrant group is
    // explicitly unbounded — that node asked for parallelism — so it keeps the
    // default rather than being second-guessed.
    //
    // Exact for the groups that exist HERE, which is the one limitation: a
    // MultiThreadedExecutor fixes its pool at construction, so a node that
    // creates a callback group later, at runtime, is left with the pool its
    // constructor implied. `--executor-threads` overrides the derivation for
    // that case. It is reachable only when running this binary directly: a
    // launch file cannot set it, because the XML parser accepts
    // `<extra_arg>` as a child of `<composable_node>` and then discards it.
    //
    // NOTE: this reduces threads, and it is NOT a throughput fix. Halving the
    // thread count was measured against peak runnable tasks over three runs
    // per arm and moved it not at all; idle executor threads block in
    // `rcl_wait` rather than sitting on the runqueue.
    std::shared_ptr<rclcpp::Executor> exec;
    if (use_multi_threaded) {
      size_t threads = executor_threads;
      if (threads == 0) {
        size_t mutually_exclusive = 0;
        bool reentrant = false;
        node_base->for_each_callback_group([&](rclcpp::CallbackGroup::SharedPtr group) {
          if (group->type() == rclcpp::CallbackGroupType::Reentrant) {
            reentrant = true;
          } else {
            ++mutually_exclusive;
          }
        });
        // 0 keeps rclcpp's own default (hardware_concurrency).
        threads = reentrant ? 0 : std::max<size_t>(mutually_exclusive, 1);
      }
      exec = std::make_shared<rclcpp::executors::MultiThreadedExecutor>(
        rclcpp::ExecutorOptions(), threads);
    } else {
      exec = play_launch_container::make_ranked_executor(full_name);
      if (!exec) {
        exec = std::make_shared<rclcpp::executors::SingleThreadedExecutor>();
      }
    }
    exec->add_node(node_base);
    exec->spin();

    exec->remove_node(node_base);
  } catch (const std::exception & ex) {
    std::string err = "Exception loading '" + plugin_name + "': " + ex.what();
    if (ready_fd >= 0) {
      write_ready(ready_fd, "ERR " + err);
    }
    rclcpp::shutdown();
    return 1;
  }

  rclcpp::shutdown();
  return 0;
}
