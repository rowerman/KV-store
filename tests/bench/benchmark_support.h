#ifndef RAFTKV_TESTS_BENCH_BENCHMARK_SUPPORT_H_
#define RAFTKV_TESTS_BENCH_BENCHMARK_SUPPORT_H_

#include <cstddef>
#include <cstdint>
#include <random>
#include <string>
#include <vector>

#include "raftkv/client/kv_client.h"
#include "raftkv/common/status.h"
#include "raftkv/server/kv_server.h"

namespace raftkv {
namespace benchmark {

enum class Target {
  kInProcess,
  kExternal,
};

enum class Workload {
  kPut,
  kGet,
  kMixed,
  kScan,
  kMissingKeyGet,
};

enum class KeyDistribution {
  kUniform,
  kZipf,
  kSequential,
};

enum class OutputFormat {
  kText,
  kJson,
};

inline constexpr long double kZipfTheta = 1.0L;

struct Options {
  Target target = Target::kInProcess;
  std::vector<KVClientEndpoint> endpoints;
  Workload workload = Workload::kPut;
  KVReadMode read_mode = KVReadMode::kReadIndex;
  uint32_t read_ratio = 70;
  KeyDistribution key_distribution = KeyDistribution::kUniform;
  uint32_t threads = 1;
  uint64_t warmup_ms = 2000;
  uint64_t duration_ms = 10000;
  uint64_t request_timeout_ms = 5000;
  uint32_t key_space = 100000;
  uint32_t key_size = 16;
  uint32_t scan_limit = 100;
  uint32_t value_size = 100;
  uint32_t preload_count = 0;
  uint32_t repeat = 1;
  uint64_t seed = 20261129;
  bool fresh_data_dir = true;
  std::string data_root = "build/benchmark-data";
  std::string server_config;
  std::string result_file;
  OutputFormat output = OutputFormat::kText;
  KVServerOptions server_options;
  uint32_t client_max_retries = 3;
  TcpClientOptions client_tcp_options;
};

struct FailureCount {
  Code code = Code::kOk;
  uint64_t count = 0;
};

struct LatencySummary {
  uint64_t completed = 0;
  uint64_t failed = 0;
  uint64_t min_ns = 0;
  uint64_t mean_ns = 0;
  uint64_t p50_ns = 0;
  uint64_t p99_ns = 0;
  uint64_t p999_ns = 0;
  uint64_t max_ns = 0;
  double qps = 0.0;
};

struct TrialResult {
  std::string name;
  std::string data_directory;
  uint64_t started_unix_ms = 0;
  uint64_t elapsed_ns = 0;
  LatencySummary latency;
  std::vector<FailureCount> failures;
  std::string message;
};

struct AggregateSummary {
  uint64_t trials = 0;
  double median_qps = 0.0;
  uint64_t median_p50_ns = 0;
  uint64_t median_p99_ns = 0;
  uint64_t median_p999_ns = 0;
  double min_qps = 0.0;
  double max_qps = 0.0;
};

struct EnvironmentInfo {
  std::string git_commit;
  std::string build_type;
  std::string compiler;
  std::string host;
  std::string kernel;
  uint64_t cpu_count = 0;
};

struct BenchmarkResult {
  EnvironmentInfo environment;
  std::vector<TrialResult> trials;
  AggregateSummary aggregate;
  bool success = true;
  std::string message;
};

std::string TargetName(Target target);
std::string WorkloadName(Workload workload);
std::string ReadModeName(KVReadMode mode);
std::string KeyDistributionName(KeyDistribution distribution);
std::string OutputFormatName(OutputFormat format);
std::string HelpText();
std::string FormatOptions(const Options& options);
std::string FormatOptionsJsonFields(const Options& options);

Status ParseOptions(int argc, char** argv, Options* options,
                    bool* help_requested);

LatencySummary SummarizeLatencies(
    std::vector<uint64_t> latencies_ns, uint64_t failures,
    uint64_t elapsed_ns);

std::string MakeBenchmarkKey(
    uint64_t ordinal, uint32_t key_space, size_t key_size,
    bool missing = false);

class KeySelector {
 public:
  KeySelector(KeyDistribution distribution, uint32_t key_space,
              size_t key_size, bool missing, uint64_t seed);

  std::string Next();

 private:
  KeyDistribution distribution_;
  uint32_t key_space_;
  size_t key_size_;
  bool missing_;
  uint64_t next_ordinal_;
  std::mt19937_64 random_;
  std::vector<long double> zipf_cumulative_;
};

EnvironmentInfo CaptureEnvironment();
AggregateSummary AggregateTrials(
    const std::vector<TrialResult>& trials);
std::string FormatResultText(
    const Options& options, const BenchmarkResult& result);
std::string FormatResultJson(
    const Options& options, const BenchmarkResult& result);
Status WriteResultFile(
    const std::string& path, const std::string& contents);

}  // namespace benchmark
}  // namespace raftkv

#endif  // RAFTKV_TESTS_BENCH_BENCHMARK_SUPPORT_H_
