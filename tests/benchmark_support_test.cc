#include "bench/benchmark_support.h"

#include <gtest/gtest.h>

#include <cstdint>
#include <iterator>
#include <string>
#include <vector>

namespace raftkv {
namespace benchmark {
namespace {

TEST(BenchmarkSupportTest, DefaultsAreValidInProcess) {
  Options options;
  char program[] = "kv_bench";
  char* argv[] = {program};
  bool help_requested = false;

  const Status status =
      ParseOptions(1, argv, &options, &help_requested);

  ASSERT_TRUE(status.ok()) << status.ToString();
  EXPECT_EQ(options.target, Target::kInProcess);
  EXPECT_TRUE(options.endpoints.empty());
  EXPECT_EQ(options.workload, Workload::kPut);
  EXPECT_EQ(options.read_mode, KVReadMode::kReadIndex);
}

TEST(BenchmarkSupportTest, ParsesLoadAndRuntimeOptions) {
  Options options;
  char program[] = "kv_bench";
  char missing[] = "--workload=get-missing";
  char read_mode[] = "--read-mode=raft-log";
  char ratio[] = "--read-ratio=35";
  char distribution[] = "--key-distribution=zipf";
  char threads[] = "--threads=4";
  char keyspace[] = "--key-space=5000";
  char keysize[] = "--key-size=20";
  char preload[] = "--preload-count=5000";
  char repeat[] = "--repeat=3";
  char bloom[] = "--bloom-filter=off";
  char block[] = "--sstable-block-size=8192";
  char group[] = "--group-commit=on";
  char entries[] = "--group-commit-max-entries=16";
  char delay[] = "--group-commit-max-delay-us=300";
  char* argv[] = {
      program, missing, read_mode, ratio, distribution, threads,
      keyspace, keysize, preload, repeat, bloom, block, group,
      entries, delay};
  bool help_requested = false;

  const Status status = ParseOptions(
      static_cast<int>(std::size(argv)), argv, &options,
      &help_requested);

  ASSERT_TRUE(status.ok()) << status.ToString();
  EXPECT_EQ(options.workload, Workload::kMissingKeyGet);
  EXPECT_EQ(options.read_mode, KVReadMode::kRaftLog);
  EXPECT_EQ(options.read_ratio, 35U);
  EXPECT_EQ(options.key_distribution, KeyDistribution::kZipf);
  EXPECT_EQ(options.threads, 4U);
  EXPECT_EQ(options.preload_count, 5000U);
  EXPECT_EQ(options.repeat, 3U);
  EXPECT_FALSE(options.server_options.storage_options.enable_bloom_filter);
  EXPECT_EQ(options.server_options.storage_options.sstable_block_size, 8192U);
  EXPECT_TRUE(options.server_options.raft_options.group_commit_enabled);
  EXPECT_EQ(options.server_options.raft_options.group_commit_max_entries, 16U);
  EXPECT_EQ(options.server_options.raft_options.group_commit_max_delay_us, 300U);
}

TEST(BenchmarkSupportTest, NormalizesLegacyAliases) {
  char program[] = "kv_bench";
  const std::vector<std::pair<std::string, KVReadMode>> aliases = {
      {"get-local", KVReadMode::kLocal},
      {"get-read-index", KVReadMode::kReadIndex},
      {"get-raft-log", KVReadMode::kRaftLog},
  };
  for (const auto& alias : aliases) {
    Options options;
    options.key_space = 1;
    options.preload_count = 1;
    std::string argument = "--workload=" + alias.first;
    char* argv[] = {program, argument.data()};
    bool help_requested = false;
    const Status status =
        ParseOptions(2, argv, &options, &help_requested);
    ASSERT_TRUE(status.ok()) << alias.first << ": " << status.ToString();
    EXPECT_EQ(options.workload, Workload::kGet);
    EXPECT_EQ(options.read_mode, alias.second);
  }
}

TEST(BenchmarkSupportTest, RejectsInvalidCrossOptions) {
  char program[] = "kv_bench";
  bool help_requested = false;
  Options options;
  char workload[] = "--workload=get";
  char keyspace[] = "--key-space=10";
  char* argv[] = {program, workload, keyspace};
  EXPECT_EQ(
      ParseOptions(3, argv, &options, &help_requested).code(),
      Code::kInvalidArgument);

  char external[] = "--target=external";
  char* external_argv[] = {program, external};
  EXPECT_EQ(
      ParseOptions(2, external_argv, &options, &help_requested).code(),
      Code::kInvalidArgument);

  char group[] = "--group-commit-max-entries=65";
  char* group_argv[] = {program, group};
  EXPECT_EQ(
      ParseOptions(2, group_argv, &options, &help_requested).code(),
      Code::kInvalidArgument);
}

TEST(BenchmarkSupportTest, GeneratesDeterministicOrderedKeys) {
  EXPECT_LT(
      MakeBenchmarkKey(0, 1000, 12),
      MakeBenchmarkKey(1, 1000, 12));
  EXPECT_EQ(MakeBenchmarkKey(0, 1000, 12).size(), 12U);
  EXPECT_EQ(
      MakeBenchmarkKey(0, 1000, 12, true).size(), 12U);

  KeySelector left(
      KeyDistribution::kZipf, 1000, 12, false, 42);
  KeySelector right(
      KeyDistribution::kZipf, 1000, 12, false, 42);
  for (int i = 0; i < 100; ++i) {
    EXPECT_EQ(left.Next(), right.Next());
  }
}

TEST(BenchmarkSupportTest, SummarizesAndAggregates) {
  const LatencySummary summary =
      SummarizeLatencies({50, 10, 40, 20, 30}, 2, 2'000'000'000ULL);
  EXPECT_EQ(summary.completed, 5U);
  EXPECT_EQ(summary.failed, 2U);
  EXPECT_EQ(summary.p50_ns, 30U);
  EXPECT_EQ(summary.p99_ns, 50U);
  EXPECT_EQ(summary.p999_ns, 50U);
  EXPECT_DOUBLE_EQ(summary.qps, 2.5);

  std::vector<TrialResult> trials(3);
  trials[0].latency.qps = 2;
  trials[1].latency.qps = 10;
  trials[2].latency.qps = 6;
  EXPECT_DOUBLE_EQ(AggregateTrials(trials).median_qps, 6);
}

TEST(BenchmarkSupportTest, FormatsTextAndJson) {
  Options options;
  options.workload = Workload::kMissingKeyGet;
  BenchmarkResult result;
  result.success = true;
  TrialResult trial;
  trial.name = "trial-0";
  trial.latency.completed = 1;
  result.trials.push_back(trial);
  const std::string text = FormatResultText(options, result);
  const std::string json = FormatResultJson(options, result);
  EXPECT_NE(text.find("workload=get-missing"), std::string::npos);
  EXPECT_NE(json.find("\"workload\":\"get-missing\""), std::string::npos);
  EXPECT_NE(json.find("\"server_runtime\":"), std::string::npos);
}

TEST(BenchmarkSupportTest, HelpStopsParsing) {
  Options options;
  char program[] = "kv_bench";
  char help[] = "--help";
  char unknown[] = "--threads=bad";
  char* argv[] = {program, help, unknown};
  bool help_requested = false;
  const Status status =
      ParseOptions(3, argv, &options, &help_requested);
  ASSERT_TRUE(status.ok()) << status.ToString();
  EXPECT_TRUE(help_requested);
}

}  // namespace
}  // namespace benchmark
}  // namespace raftkv
