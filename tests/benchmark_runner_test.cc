#include "bench/benchmark_runner.h"

#include <gtest/gtest.h>

#include <filesystem>
#include <string>

namespace raftkv {
namespace benchmark {
namespace {

TEST(BenchmarkRunnerTest, RunsSmallMissingKeyTrialInProcess) {
  Options options;
  options.target = Target::kInProcess;
  options.workload = Workload::kMissingKeyGet;
  options.key_space = 20;
  options.key_size = 16;
  options.preload_count = 20;
  options.threads = 2;
  options.warmup_ms = 100;
  options.duration_ms = 300;
  options.scan_limit = 10;
  options.value_size = 32;
  options.repeat = 1;
  options.client_max_retries = 5;
  options.server_options.raft_options.heartbeat_interval_ms = 30;
  options.server_options.raft_options.election_timeout_min_ms = 800;
  options.server_options.raft_options.election_timeout_max_ms = 1200;
  options.data_root =
      (std::filesystem::temp_directory_path() /
       "raftkv-benchmark-runner-test").string();

  BenchmarkResult result;
  const Status status = RunBenchmark(options, &result);

  ASSERT_TRUE(status.ok()) << status.ToString();
  ASSERT_EQ(result.trials.size(), 1U);
  EXPECT_GT(result.trials[0].latency.completed, 0U);
  EXPECT_EQ(result.trials[0].latency.failed, 0U);
  EXPECT_TRUE(result.trials[0].failures.empty());
  EXPECT_TRUE(result.success) << result.message;
  EXPECT_EQ(result.aggregate.trials, 1U);
}

}  // namespace
}  // namespace benchmark
}  // namespace raftkv
