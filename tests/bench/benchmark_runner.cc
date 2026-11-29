#include "bench/benchmark_runner.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <random>
#include <set>
#include <string>
#include <thread>
#include <unordered_set>
#include <utility>
#include <vector>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include "raftkv/client/kv_client.h"
#include "raftkv/net/event_loop.h"
#include "raftkv/server/kv_server.h"

namespace raftkv {
namespace benchmark {
namespace {

using Clock = std::chrono::steady_clock;

uint64_t UnixMilliseconds() {
  return static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::milliseconds>(
          std::chrono::system_clock::now().time_since_epoch())
          .count());
}

std::string MakeValue(
    const std::string& key, uint32_t value_size) {
  uint64_t hash = 1469598103934665603ULL;
  for (unsigned char character : key) {
    hash ^= character;
    hash *= 1099511628211ULL;
  }
  std::string value(value_size, 'v');
  for (size_t index = 0; index < value.size(); ++index) {
    value[index] = static_cast<char>(
        'a' + ((hash >> ((index % 8) * 8)) + index) % 26);
  }
  return value;
}

KVClientOptions ClientOptionsFor(
    const Options& options,
    const std::vector<KVClientEndpoint>& endpoints) {
  KVClientOptions client_options;
  client_options.endpoints = endpoints;
  client_options.request_timeout_ms = options.request_timeout_ms;
  client_options.max_retries = options.client_max_retries;
  client_options.tcp_client_options = options.client_tcp_options;
  return client_options;
}

struct PreloadOutput {
  bool success = true;
  std::string message;
};

PreloadOutput PreloadThread(
    const Options& options,
    const std::vector<KVClientEndpoint>& endpoints,
    uint32_t worker_id, uint32_t worker_count) {
  PreloadOutput output;
  EventLoop loop;
  std::unique_ptr<KVClient> client;
  Status status = KVClient::Create(
      &loop, ClientOptionsFor(options, endpoints), &client);
  if (!status.ok()) {
    output.success = false;
    output.message = status.ToString();
    return output;
  }
  status = client->Start();
  if (!status.ok()) {
    output.success = false;
    output.message = status.ToString();
    return output;
  }

  const uint64_t total = options.preload_count;
  const uint64_t begin = total * worker_id / worker_count;
  const uint64_t end = total * (worker_id + 1) / worker_count;
  uint64_t ordinal = begin;
  std::function<void()> send_next;
  send_next = [&] {
    if (ordinal >= end) {
      client->Stop();
      loop.Quit();
      return;
    }
    const std::string key = MakeBenchmarkKey(
        ordinal, options.key_space, options.key_size);
    const uint64_t current = ordinal++;
    status = client->Put(
        key, MakeValue(key, options.value_size),
        [&, current](Status result) {
          if (!result.ok()) {
            output.success = false;
            output.message =
                "preload key " + std::to_string(current) + ": " +
                result.ToString();
            client->Stop();
            loop.Quit();
            return;
          }
          send_next();
        });
    if (!status.ok()) {
      output.success = false;
      output.message =
          "preload key " + std::to_string(current) + ": " +
          status.ToString();
      client->Stop();
      loop.Quit();
    }
  };

  loop.RunAfter(50, send_next);
  loop.Loop();
  return output;
}

PreloadOutput RunPreload(
    const Options& options,
    const std::vector<KVClientEndpoint>& endpoints) {
  if (options.preload_count == 0) {
    return PreloadOutput{};
  }
  const uint32_t worker_count =
      std::max<uint32_t>(
          1, std::min(options.threads, options.preload_count));
  std::vector<PreloadOutput> outputs(worker_count);
  std::vector<std::thread> threads;
  threads.reserve(worker_count);
  for (uint32_t worker = 0; worker < worker_count; ++worker) {
    threads.emplace_back([&, worker] {
      outputs[worker] =
          PreloadThread(options, endpoints, worker, worker_count);
    });
  }
  for (std::thread& thread : threads) {
    thread.join();
  }
  for (const PreloadOutput& output : outputs) {
    if (!output.success) {
      return output;
    }
  }
  return PreloadOutput{};
}

struct WorkerOutput {
  std::vector<uint64_t> latencies_ns;
  std::map<Code, uint64_t> failures;
  uint64_t warmup_failures = 0;
  Clock::time_point measurement_begin{};
  Clock::time_point measurement_end{};
  std::string fatal_error;
};

void FinishWorker(
    KVClient* client, EventLoop* loop,
    Clock::time_point now, WorkerOutput* output) {
  if (output->measurement_end == Clock::time_point{}) {
    output->measurement_end = now;
  }
  client->Stop();
  loop->Quit();
}

WorkerOutput RunLoadWorker(
    const Options& options,
    const std::vector<KVClientEndpoint>& endpoints,
    uint32_t worker_id) {
  EventLoop loop;
  std::unique_ptr<KVClient> client;
  WorkerOutput output;
  Status status = KVClient::Create(
      &loop, ClientOptionsFor(options, endpoints), &client);
  if (!status.ok()) {
    output.fatal_error = status.ToString();
    return output;
  }
  status = client->Start();
  if (!status.ok()) {
    output.fatal_error = status.ToString();
    return output;
  }

  const uint64_t worker_seed =
      options.seed ^
      (static_cast<uint64_t>(worker_id + 1) *
       0x9E3779B97F4A7C15ULL);
  KeySelector existing_keys(
      options.key_distribution, options.key_space,
      options.key_size, false, worker_seed);
  KeySelector missing_keys(
      KeyDistribution::kUniform, options.key_space,
      options.key_size, true,
      worker_seed ^ 0xD1B54A32D192ED03ULL);
  std::mt19937_64 random(
      worker_seed ^ 0x94D049BB133111EBULL);
  std::uniform_int_distribution<uint32_t> percentage(0, 99);

  enum class Phase { kWarmup, kMeasure };
  Phase phase = Phase::kWarmup;
  const Clock::time_point warmup_deadline =
      Clock::now() + std::chrono::milliseconds(options.warmup_ms);
  Clock::time_point measure_deadline{};

  const auto complete = [&](Clock::time_point started, Status result) {
    const Clock::time_point now = Clock::now();
    if (phase == Phase::kWarmup) {
      if (!result.ok()) {
        ++output.warmup_failures;
      }
    } else if (result.ok()) {
      output.latencies_ns.push_back(
          static_cast<uint64_t>(
              std::chrono::duration_cast<std::chrono::nanoseconds>(
                  now - started)
                  .count()));
    } else {
      ++output.failures[result.code()];
    }
    if (phase == Phase::kMeasure && now >= measure_deadline) {
      FinishWorker(client.get(), &loop, now, &output);
    }
  };

  std::function<void()> issue;
  issue = [&] {
    const Clock::time_point now = Clock::now();
    if (phase == Phase::kWarmup && now >= warmup_deadline) {
      phase = Phase::kMeasure;
      output.measurement_begin = now;
      measure_deadline =
          now + std::chrono::milliseconds(options.duration_ms);
    }
    if (phase == Phase::kMeasure && now >= measure_deadline) {
      FinishWorker(client.get(), &loop, now, &output);
      return;
    }

    const Clock::time_point started = Clock::now();
    auto after = [&, started](Status result) mutable {
      complete(started, std::move(result));
      if (output.measurement_end == Clock::time_point{}) {
        issue();
      }
    };

    Status submit = Status::OK();
    const std::string key =
        options.workload == Workload::kMissingKeyGet
            ? missing_keys.Next()
            : existing_keys.Next();
    switch (options.workload) {
      case Workload::kPut:
        submit = client->Put(
            key, MakeValue(key, options.value_size),
            [after](Status result) mutable {
              after(std::move(result));
            });
        break;
      case Workload::kGet:
        submit = client->Get(
            key, options.read_mode,
            [after, key, value_size = options.value_size,
             validate_value =
                 options.read_mode != KVReadMode::kLocal](
                Status result, std::string value) mutable {
              if (validate_value && result.ok() &&
                  value != MakeValue(key, value_size)) {
                result = Status::Corruption(
                    "benchmark get value mismatch");
              } else if (!validate_value &&
                         result.code() == Code::kNotFound) {
                result = Status::OK();
              }
              after(std::move(result));
            });
        break;
      case Workload::kMissingKeyGet:
        submit = client->Get(
            key, options.read_mode,
            [after](Status result, std::string) mutable {
              if (result.code() == Code::kNotFound) {
                result = Status::OK();
              } else if (result.ok()) {
                result = Status::Corruption(
                    "missing key unexpectedly exists");
              }
              after(std::move(result));
            });
        break;
      case Workload::kScan:
        submit = client->Scan(
            key, std::string(), options.scan_limit,
            [after](Status result, KVClientScanResult) mutable {
              after(std::move(result));
            });
        break;
      case Workload::kMixed:
        if (percentage(random) < options.read_ratio) {
          submit = client->Get(
              key, options.read_mode,
              [after](Status result, std::string) mutable {
                after(std::move(result));
              });
        } else {
          submit = client->Put(
              key, MakeValue(key, options.value_size),
              [after](Status result) mutable {
                after(std::move(result));
              });
        }
        break;
    }
    if (!submit.ok()) {
      complete(started, submit);
      if (output.measurement_end == Clock::time_point{}) {
        loop.RunAfter(1, issue);
      }
    }
  };

  loop.RunAfter(50, issue);
  loop.Loop();
  if (output.measurement_begin == Clock::time_point{}) {
    output.measurement_begin = output.measurement_end;
  }
  return output;
}

struct NodeControl {
  std::mutex mutex;
  std::condition_variable ready_cv;
  bool ready = false;
  Status start_status;
  EventLoop* loop = nullptr;
  KVServer* server = nullptr;
};

struct NodeRuntime {
  std::shared_ptr<NodeControl> control =
      std::make_shared<NodeControl>();
  std::thread thread;

  void Start(KVServerOptions options) {
    thread = std::thread(
        [control = control, options = std::move(options)]() mutable {
          EventLoop loop;
          std::unique_ptr<KVServer> server;
          Status status = KVServer::Create(
              &loop, std::move(options), &server);
          if (status.ok()) {
            status = server->Start();
          }
          {
            std::lock_guard<std::mutex> lock(control->mutex);
            control->start_status = status;
            control->loop = status.ok() ? &loop : nullptr;
            control->server = status.ok() ? server.get() : nullptr;
            control->ready = true;
          }
          control->ready_cv.notify_all();
          if (status.ok()) {
            loop.Loop();
            {
              std::lock_guard<std::mutex> lock(control->mutex);
              control->loop = nullptr;
              control->server = nullptr;
            }
            server->Stop();
          }
        });
  }

  Status WaitReady() {
    std::unique_lock<std::mutex> lock(control->mutex);
    control->ready_cv.wait(
        lock, [this] { return control->ready; });
    return control->start_status;
  }

  RaftNodeStatus GetStatus() {
    std::lock_guard<std::mutex> lock(control->mutex);
    if (control->server == nullptr) {
      return RaftNodeStatus{};
    }
    return control->server->GetRaftStatus();
  }

  void Stop() {
    std::unique_lock<std::mutex> lock(control->mutex);
    control->ready_cv.wait(
        lock, [this] { return control->ready; });
    if (control->loop != nullptr) {
      control->loop->Quit();
    }
    lock.unlock();
    if (thread.joinable()) {
      thread.join();
    }
  }
};

Status FindFreePorts(
    size_t count, std::vector<uint16_t>* ports) {
  ports->clear();
  std::unordered_set<uint16_t> unique;
  for (size_t index = 0; index < count; ++index) {
    bool found = false;
    for (int attempt = 0; attempt < 100 && !found; ++attempt) {
      const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
      if (fd < 0) {
        return Status::IOError("create benchmark port socket");
      }
      sockaddr_in address {};
      address.sin_family = AF_INET;
      address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
      address.sin_port = 0;
      Status status = Status::OK();
      if (::bind(
              fd, reinterpret_cast<sockaddr*>(&address),
              sizeof(address)) != 0) {
        status = Status::IOError("bind benchmark port socket");
      }
      socklen_t length = sizeof(address);
      if (status.ok() &&
          ::getsockname(
              fd, reinterpret_cast<sockaddr*>(&address),
              &length) != 0) {
        status = Status::IOError("read benchmark port");
      }
      ::close(fd);
      if (!status.ok()) {
        return status;
      }
      const uint16_t port = ntohs(address.sin_port);
      if (port != 0 && unique.insert(port).second) {
        ports->push_back(port);
        found = true;
      }
    }
    if (!found) {
      return Status::IOError("cannot reserve benchmark port");
    }
  }
  return Status::OK();
}

class InProcessCluster {
 public:
  ~InProcessCluster() { Stop(); }

  Status Start(
      const Options& options, const std::string& data_root,
      std::vector<KVClientEndpoint>* endpoints) {
    std::vector<uint16_t> ports;
    Status status = FindFreePorts(3, &ports);
    if (!status.ok()) {
      return status;
    }
    nodes_.resize(3);
    for (uint32_t index = 0; index < 3; ++index) {
      KVServerOptions node_options = options.server_options;
      const uint32_t node_id = index + 1;
      node_options.listen_ip = "127.0.0.1";
      node_options.local_node =
          RaftPeerAddress{node_id, "127.0.0.1", ports[index]};
      node_options.peers.clear();
      for (uint32_t peer = 1; peer <= 3; ++peer) {
        if (peer != node_id) {
          node_options.peers.push_back(
              RaftPeerAddress{
                  peer, "127.0.0.1", ports[peer - 1]});
        }
      }
      node_options.data_directory =
          (std::filesystem::path(data_root) /
           ("node-" + std::to_string(node_id))).string();
      if (node_options.raft_options.random_seed != 0) {
        node_options.raft_options.random_seed += node_id;
      }
      nodes_[index].Start(std::move(node_options));
    }
    for (NodeRuntime& node : nodes_) {
      status = node.WaitReady();
      if (!status.ok()) {
        Stop();
        return status;
      }
    }
    status = WaitForLeader();
    if (!status.ok()) {
      return status;
    }
    endpoints->clear();
    for (uint16_t port : ports) {
      endpoints->push_back({"127.0.0.1", port});
    }
    return Status::OK();
  }

  void Stop() {
    for (NodeRuntime& node : nodes_) {
      node.Stop();
    }
    nodes_.clear();
  }

 private:
  Status WaitForLeader() {
    const auto deadline = Clock::now() + std::chrono::seconds(30);
    uint32_t stable_leader = 0;
    uint64_t stable_term = 0;
    Clock::time_point stable_since{};
    while (Clock::now() < deadline) {
      std::vector<RaftNodeStatus> statuses;
      for (NodeRuntime& node : nodes_) {
        statuses.push_back(node.GetStatus());
      }
      uint32_t leader = 0;
      bool consistent = true;
      for (const RaftNodeStatus& status : statuses) {
        if (!status.running ||
            status.last_applied < status.commit_index) {
          consistent = false;
        }
        if (status.role == Role::kLeader) {
          if (leader != 0) {
            consistent = false;
          }
          leader = status.leader_id;
        }
      }
      if (leader == 0) {
        consistent = false;
      }
      for (const RaftNodeStatus& status : statuses) {
        if (status.leader_id != leader ||
            status.current_term != statuses.front().current_term) {
          consistent = false;
        }
      }
      if (consistent) {
        if (stable_leader == leader &&
            stable_term == statuses.front().current_term) {
          if (Clock::now() - stable_since >=
              std::chrono::milliseconds(500)) {
            return Status::OK();
          }
        } else {
          stable_leader = leader;
          stable_term = statuses.front().current_term;
          stable_since = Clock::now();
        }
      } else {
        stable_leader = 0;
        stable_term = 0;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    return Status::Timeout("benchmark cluster has no stable leader");
  }

  std::vector<NodeRuntime> nodes_;
};

TrialResult RunTrial(
    const Options& options,
    const std::vector<KVClientEndpoint>& endpoints,
    const std::string& trial_name,
    const std::string& data_directory) {
  TrialResult trial;
  trial.name = trial_name;
  trial.data_directory = data_directory;
  trial.started_unix_ms = UnixMilliseconds();

  const PreloadOutput preload = RunPreload(options, endpoints);
  if (!preload.success) {
    trial.message = preload.message;
    return trial;
  }

  std::vector<WorkerOutput> outputs(options.threads);
  std::vector<std::thread> threads;
  for (uint32_t worker = 0; worker < options.threads; ++worker) {
    threads.emplace_back([&, worker] {
      outputs[worker] =
          RunLoadWorker(options, endpoints, worker);
    });
  }
  for (std::thread& thread : threads) {
    thread.join();
  }

  std::vector<uint64_t> latencies;
  std::map<Code, uint64_t> failures;
  Clock::time_point begin{};
  Clock::time_point end{};
  for (const WorkerOutput& output : outputs) {
    if (!output.fatal_error.empty()) {
      trial.message = output.fatal_error;
    }
    if (output.warmup_failures != 0 && trial.message.empty()) {
      trial.message =
          "warmup failures=" +
          std::to_string(output.warmup_failures);
    }
    latencies.insert(
        latencies.end(), output.latencies_ns.begin(),
        output.latencies_ns.end());
    for (const auto& failure : output.failures) {
      failures[failure.first] += failure.second;
    }
    if (output.measurement_begin != Clock::time_point{} &&
        (begin == Clock::time_point{} ||
         output.measurement_begin < begin)) {
      begin = output.measurement_begin;
    }
    if (output.measurement_end > end) {
      end = output.measurement_end;
    }
  }
  uint64_t elapsed_ns = 0;
  if (begin != Clock::time_point{} && end > begin) {
    elapsed_ns = static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            end - begin)
            .count());
  }
  uint64_t failure_count = 0;
  for (const auto& failure : failures) {
    failure_count += failure.second;
    trial.failures.push_back(
        FailureCount{failure.first, failure.second});
  }
  trial.elapsed_ns = elapsed_ns;
  trial.latency = SummarizeLatencies(
      std::move(latencies), failure_count, elapsed_ns);
  if (failure_count != 0 || !trial.message.empty() ||
      trial.latency.completed == 0) {
    trial.message = trial.message.empty()
                        ? "benchmark has failed requests"
                        : trial.message;
  }
  return trial;
}

Status FreshDirectory(
    const Options& options, uint32_t trial_index,
    std::string* directory) {
  if (directory == nullptr) {
    return Status::InvalidArgument(
        "benchmark directory output is null");
  }
  std::error_code absolute_error;
  std::filesystem::path root =
      std::filesystem::absolute(options.data_root, absolute_error);
  if (absolute_error) {
    return Status::IOError(
        "resolve benchmark data root: " +
        absolute_error.message());
  }
  if (options.fresh_data_dir) {
    root /= "run-" + std::to_string(::getpid()) + "-" +
            std::to_string(UnixMilliseconds()) + "-" +
            std::to_string(trial_index);
  } else {
    root /= "trial-" + std::to_string(trial_index);
  }
  std::error_code error;
  std::filesystem::create_directories(root, error);
  if (error) {
    return Status::IOError(
        "create benchmark data root: " + error.message());
  }
  *directory = root.string();
  return Status::OK();
}

}  // namespace

Status RunBenchmark(
    const Options& options, BenchmarkResult* result) {
  if (result == nullptr) {
    return Status::InvalidArgument(
        "benchmark result output is null");
  }
  *result = BenchmarkResult{};
  result->environment = CaptureEnvironment();

  for (uint32_t trial_index = 0;
       trial_index < options.repeat; ++trial_index) {
    std::string data_directory;
    std::vector<KVClientEndpoint> endpoints;
    TrialResult trial;
    if (options.target == Target::kInProcess) {
      Status status = FreshDirectory(
          options, trial_index, &data_directory);
      if (!status.ok()) {
        return status;
      }
      InProcessCluster cluster;
      status = cluster.Start(options, data_directory, &endpoints);
      if (!status.ok()) {
        trial.name = "trial-" + std::to_string(trial_index);
        trial.data_directory = data_directory;
        trial.started_unix_ms = UnixMilliseconds();
        trial.message = status.ToString();
        result->trials.push_back(std::move(trial));
        result->success = false;
        result->message = status.ToString();
        continue;
      }
      trial = RunTrial(
          options, endpoints,
          "trial-" + std::to_string(trial_index),
          data_directory);
      cluster.Stop();
      if (trial.latency.failed == 0 &&
          trial.latency.completed != 0 &&
          trial.message.empty() &&
          options.fresh_data_dir) {
        std::error_code error;
        std::filesystem::remove_all(data_directory, error);
      }
    } else {
      trial = RunTrial(
          options, options.endpoints,
          "trial-" + std::to_string(trial_index), std::string());
    }

    const bool trial_success =
        trial.latency.failed == 0 &&
        trial.latency.completed != 0 &&
        trial.message.empty();
    result->success = result->success && trial_success;
    if (!trial_success && result->message.empty()) {
      result->message =
          "trial-" + std::to_string(trial_index) +
          ": " + trial.message;
    }
    result->trials.push_back(std::move(trial));
  }
  result->aggregate = AggregateTrials(result->trials);
  return Status::OK();
}

}  // namespace benchmark
}  // namespace raftkv
