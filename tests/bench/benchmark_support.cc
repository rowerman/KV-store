#include "bench/benchmark_support.h"

#include <algorithm>
#include <arpa/inet.h>
#include <charconv>
#include <cmath>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <limits>
#include <sstream>
#include <string_view>
#include <sys/utsname.h>
#include <unistd.h>
#include <unordered_set>
#include <utility>

#include "raftkv/server/server_config.h"

namespace raftkv {
namespace benchmark {
namespace {

constexpr uint32_t kMaxThreads = 1024;
constexpr uint32_t kMaxRepeat = 1000;
constexpr uint32_t kMaxKeySize = 1024;
constexpr uint32_t kMaxValueSize = 1024U * 1024U;
constexpr uint32_t kMaxGroupCommitEntries = 64;

bool StartsWith(std::string_view value, std::string_view prefix) {
  return value.substr(0, prefix.size()) == prefix;
}

template <typename Integer>
Status ParseInteger(std::string_view text, Integer* value) {
  if (text.empty() || value == nullptr) {
    return Status::InvalidArgument("benchmark integer is empty");
  }
  Integer parsed = 0;
  const auto result =
      std::from_chars(text.data(), text.data() + text.size(), parsed);
  if (result.ec != std::errc() ||
      result.ptr != text.data() + text.size()) {
    return Status::InvalidArgument(
        "benchmark integer is invalid: " + std::string(text));
  }
  *value = parsed;
  return Status::OK();
}

Status ParseBool(std::string_view text, bool* value) {
  if (value == nullptr) {
    return Status::InvalidArgument("benchmark bool output is null");
  }
  if (text == "true" || text == "on" || text == "1") {
    *value = true;
    return Status::OK();
  }
  if (text == "false" || text == "off" || text == "0") {
    *value = false;
    return Status::OK();
  }
  return Status::InvalidArgument(
      "benchmark bool is invalid: " + std::string(text));
}

std::string JsonString(std::string_view value) {
  std::string output = "\"";
  for (char character : value) {
    switch (character) {
      case '\\':
        output += "\\\\";
        break;
      case '"':
        output += "\\\"";
        break;
      case '\n':
        output += "\\n";
        break;
      case '\r':
        output += "\\r";
        break;
      case '\t':
        output += "\\t";
        break;
      default:
        output.push_back(character);
        break;
    }
  }
  output.push_back('"');
  return output;
}

void SeparateJsonField(std::ostringstream* output, bool* first) {
  if (!*first) {
    *output << ',';
  }
  *first = false;
}

template <typename T>
void AppendJsonField(
    std::ostringstream* output, const char* name, T value,
    bool* first) {
  SeparateJsonField(output, first);
  *output << JsonString(name) << ':' << value;
}

void AppendJsonStringField(
    std::ostringstream* output, const char* name,
    const std::string& value, bool* first) {
  SeparateJsonField(output, first);
  *output << JsonString(name) << ':' << JsonString(value);
}

void AppendJsonBoolField(
    std::ostringstream* output, const char* name,
    bool value, bool* first) {
  AppendJsonField(output, name, value ? "true" : "false", first);
}

std::string FormatEndpoint(const KVClientEndpoint& endpoint) {
  return endpoint.host + ":" + std::to_string(endpoint.port);
}

Status ParseEndpoint(
    std::string_view text, KVClientEndpoint* endpoint) {
  if (endpoint == nullptr || text.empty()) {
    return Status::InvalidArgument("benchmark endpoint is empty");
  }
  const size_t separator = text.find(':');
  if (separator == std::string_view::npos ||
      text.find(':', separator + 1) != std::string_view::npos) {
    return Status::InvalidArgument(
        "benchmark endpoint is invalid: " + std::string(text));
  }
  const std::string host(text.substr(0, separator));
  in_addr address {};
  if (host.empty() ||
      ::inet_pton(AF_INET, host.c_str(), &address) != 1) {
    return Status::InvalidArgument(
        "benchmark endpoint host is not IPv4: " + host);
  }
  uint32_t port = 0;
  Status status = ParseInteger(text.substr(separator + 1), &port);
  if (!status.ok()) {
    return status;
  }
  if (port == 0 ||
      port > std::numeric_limits<uint16_t>::max()) {
    return Status::InvalidArgument("benchmark endpoint port is invalid");
  }
  endpoint->host = host;
  endpoint->port = static_cast<uint16_t>(port);
  return Status::OK();
}

Status ParseEndpoints(
    std::string_view text, std::vector<KVClientEndpoint>* endpoints) {
  if (endpoints == nullptr || text.empty()) {
    return Status::InvalidArgument("benchmark endpoint list is empty");
  }
  std::vector<KVClientEndpoint> parsed;
  std::unordered_set<std::string> unique;
  size_t begin = 0;
  while (begin <= text.size()) {
    const size_t end = text.find(',', begin);
    const std::string_view item = text.substr(
        begin, end == std::string_view::npos
                   ? text.size() - begin
                   : end - begin);
    KVClientEndpoint endpoint;
    Status status = ParseEndpoint(item, &endpoint);
    if (!status.ok()) {
      return status;
    }
    if (!unique.insert(FormatEndpoint(endpoint)).second) {
      return Status::InvalidArgument("benchmark endpoint is duplicated");
    }
    parsed.push_back(std::move(endpoint));
    if (end == std::string_view::npos) {
      break;
    }
    begin = end + 1;
  }
  *endpoints = std::move(parsed);
  return Status::OK();
}

Status ParseTarget(std::string_view text, Target* target) {
  if (text == "in-process") {
    *target = Target::kInProcess;
  } else if (text == "external") {
    *target = Target::kExternal;
  } else {
    return Status::InvalidArgument(
        "unknown benchmark target: " + std::string(text));
  }
  return Status::OK();
}

Status ParseWorkload(std::string_view text, Workload* workload,
                     KVReadMode* read_mode) {
  if (text == "put") {
    *workload = Workload::kPut;
  } else if (text == "get") {
    *workload = Workload::kGet;
  } else if (text == "get-local") {
    *workload = Workload::kGet;
    *read_mode = KVReadMode::kLocal;
  } else if (text == "get-read-index") {
    *workload = Workload::kGet;
    *read_mode = KVReadMode::kReadIndex;
  } else if (text == "get-raft-log") {
    *workload = Workload::kGet;
    *read_mode = KVReadMode::kRaftLog;
  } else if (text == "mixed") {
    *workload = Workload::kMixed;
  } else if (text == "scan") {
    *workload = Workload::kScan;
  } else if (text == "get-missing") {
    *workload = Workload::kMissingKeyGet;
  } else {
    return Status::InvalidArgument(
        "unknown benchmark workload: " + std::string(text));
  }
  return Status::OK();
}

Status ParseReadMode(std::string_view text, KVReadMode* mode) {
  if (text == "local") {
    *mode = KVReadMode::kLocal;
  } else if (text == "raft-log") {
    *mode = KVReadMode::kRaftLog;
  } else if (text == "read-index") {
    *mode = KVReadMode::kReadIndex;
  } else {
    return Status::InvalidArgument(
        "unknown benchmark read mode: " + std::string(text));
  }
  return Status::OK();
}

Status ParseKeyDistribution(
    std::string_view text, KeyDistribution* distribution) {
  if (text == "uniform") {
    *distribution = KeyDistribution::kUniform;
  } else if (text == "zipf") {
    *distribution = KeyDistribution::kZipf;
  } else if (text == "sequential") {
    *distribution = KeyDistribution::kSequential;
  } else {
    return Status::InvalidArgument(
        "unknown benchmark key distribution: " + std::string(text));
  }
  return Status::OK();
}

Status ParseOutputFormat(
    std::string_view text, OutputFormat* format) {
  if (text == "text") {
    *format = OutputFormat::kText;
  } else if (text == "json") {
    *format = OutputFormat::kJson;
  } else {
    return Status::InvalidArgument(
        "unknown benchmark output format: " + std::string(text));
  }
  return Status::OK();
}

uint64_t Percentile(
    const std::vector<uint64_t>& sorted, uint32_t basis_points) {
  if (sorted.empty()) {
    return 0;
  }
  const uint64_t rank =
      (static_cast<uint64_t>(basis_points) * sorted.size() + 9999U) /
      10000U;
  const size_t index =
      static_cast<size_t>(std::max<uint64_t>(1, rank) - 1);
  return sorted[std::min(index, sorted.size() - 1)];
}

uint64_t Median(std::vector<uint64_t> values) {
  if (values.empty()) {
    return 0;
  }
  std::sort(values.begin(), values.end());
  const size_t middle = values.size() / 2;
  if (values.size() % 2 != 0) {
    return values[middle];
  }
  return values[middle - 1] / 2 + values[middle] / 2 +
         (values[middle - 1] % 2 + values[middle] % 2) / 2;
}

double MedianDouble(std::vector<double> values) {
  if (values.empty()) {
    return 0.0;
  }
  std::sort(values.begin(), values.end());
  const size_t middle = values.size() / 2;
  if (values.size() % 2 != 0) {
    return values[middle];
  }
  return (values[middle - 1] + values[middle]) / 2.0;
}

struct ServerOverrides {
  bool has_bloom_filter = false;
  bool enable_bloom_filter = true;
  bool has_sstable_block_size = false;
  size_t sstable_block_size = 0;
  bool has_group_commit = false;
  bool group_commit_enabled = false;
  bool has_group_entries = false;
  uint32_t group_commit_max_entries = 0;
  bool has_group_delay = false;
  uint64_t group_commit_max_delay_us = 0;
};

void ApplyServerOverrides(
    const ServerOverrides& overrides, KVServerOptions* options) {
  if (overrides.has_bloom_filter) {
    options->storage_options.enable_bloom_filter =
        overrides.enable_bloom_filter;
  }
  if (overrides.has_sstable_block_size) {
    options->storage_options.sstable_block_size =
        overrides.sstable_block_size;
  }
  if (overrides.has_group_commit) {
    options->raft_options.group_commit_enabled =
        overrides.group_commit_enabled;
  }
  if (overrides.has_group_entries) {
    options->raft_options.group_commit_max_entries =
        overrides.group_commit_max_entries;
  }
  if (overrides.has_group_delay) {
    options->raft_options.group_commit_max_delay_us =
        overrides.group_commit_max_delay_us;
  }
}

Status ValidateOptions(const Options& options) {
  if (options.target == Target::kInProcess) {
    if (!options.endpoints.empty()) {
      return Status::InvalidArgument(
          "in-process target does not accept endpoints");
    }
    if (options.data_root.empty()) {
      return Status::InvalidArgument(
          "in-process target requires a data root");
    }
  } else {
    if (options.endpoints.empty()) {
      return Status::InvalidArgument(
          "external target requires endpoints");
    }
    if (options.server_config.empty()) {
      return Status::InvalidArgument(
          "external target requires server-config");
    }
  }
  if (options.threads == 0 || options.threads > kMaxThreads) {
    return Status::InvalidArgument("benchmark thread count is invalid");
  }
  if (options.duration_ms == 0) {
    return Status::InvalidArgument("benchmark duration is zero");
  }
  if (options.request_timeout_ms == 0) {
    return Status::InvalidArgument("benchmark request timeout is zero");
  }
  if (options.key_space == 0) {
    return Status::InvalidArgument("benchmark key space is zero");
  }
  if (options.key_size == 0 || options.key_size > kMaxKeySize) {
    return Status::InvalidArgument("benchmark key size is invalid");
  }
  if (options.value_size > kMaxValueSize) {
    return Status::InvalidArgument("benchmark value size exceeds 1 MiB");
  }
  if (options.scan_limit == 0 ||
      options.scan_limit > kKvClientMaxScanLimit) {
    return Status::InvalidArgument("benchmark scan limit is invalid");
  }
  if (options.read_ratio > 100) {
    return Status::InvalidArgument("benchmark read ratio is invalid");
  }
  if (options.repeat == 0 || options.repeat > kMaxRepeat) {
    return Status::InvalidArgument("benchmark repeat count is invalid");
  }
  if (options.preload_count > options.key_space) {
    return Status::InvalidArgument(
        "benchmark preload count exceeds key space");
  }
  const std::string width =
      std::to_string(static_cast<uint64_t>(options.key_space) - 1);
  if (options.key_size < width.size() + 1) {
    return Status::InvalidArgument(
        "benchmark key size cannot encode key space");
  }
  if ((options.workload == Workload::kGet ||
       options.workload == Workload::kMixed) &&
      options.preload_count != options.key_space) {
    return Status::InvalidArgument(
        "get and mixed require preload-count=key-space");
  }
  if ((options.workload == Workload::kScan ||
       options.workload == Workload::kMissingKeyGet) &&
      options.preload_count == 0) {
    return Status::InvalidArgument(
        "scan and get-missing require preloaded data");
  }
  const RaftNodeOptions& raft = options.server_options.raft_options;
  if (raft.group_commit_max_entries == 0 ||
      raft.group_commit_max_entries > kMaxGroupCommitEntries ||
      raft.group_commit_max_delay_us == 0 ||
      raft.raft_log_read_timeout_ms == 0 ||
      options.server_options.raft_log_options.segment_size == 0 ||
      options.server_options.storage_options.sstable_block_size == 0 ||
      options.server_options.storage_options.sstable_block_size >
          kSSTableMaxBlockSize) {
    return Status::InvalidArgument("benchmark runtime profile is invalid");
  }
  if (options.client_tcp_options.initial_retry_delay_ms == 0 ||
      options.client_tcp_options.max_retry_delay_ms <
          options.client_tcp_options.initial_retry_delay_ms) {
    return Status::InvalidArgument(
        "benchmark client TCP retry profile is invalid");
  }
  return Status::OK();
}

}  // namespace

std::string TargetName(Target target) {
  return target == Target::kInProcess ? "in-process" : "external";
}

std::string WorkloadName(Workload workload) {
  switch (workload) {
    case Workload::kPut:
      return "put";
    case Workload::kGet:
      return "get";
    case Workload::kMixed:
      return "mixed";
    case Workload::kScan:
      return "scan";
    case Workload::kMissingKeyGet:
      return "get-missing";
  }
  return "unknown";
}

std::string ReadModeName(KVReadMode mode) {
  switch (mode) {
    case KVReadMode::kLocal:
      return "local";
    case KVReadMode::kRaftLog:
      return "raft-log";
    case KVReadMode::kReadIndex:
      return "read-index";
  }
  return "unknown";
}

std::string KeyDistributionName(KeyDistribution distribution) {
  switch (distribution) {
    case KeyDistribution::kUniform:
      return "uniform";
    case KeyDistribution::kZipf:
      return "zipf";
    case KeyDistribution::kSequential:
      return "sequential";
  }
  return "unknown";
}

std::string OutputFormatName(OutputFormat format) {
  return format == OutputFormat::kText ? "text" : "json";
}

std::string HelpText() {
  return
      "Usage: kv_bench [options]\n"
      "  --target=in-process|external\n"
      "  --endpoints=HOST:PORT,...\n"
      "  --server-config=PATH\n"
      "  --data-root=PATH\n"
      "  --fresh-data-dir=true|false\n"
      "  --workload=put|get|mixed|scan|get-missing\n"
      "  --read-mode=local|raft-log|read-index\n"
      "  --read-ratio=N\n"
      "  --key-distribution=uniform|zipf|sequential\n"
      "  --key-space=N --key-size=N --value-size=N\n"
      "  --preload-count=N --repeat=N --seed=N\n"
      "  --threads=N --warmup-ms=N --duration-ms=N\n"
      "  --request-timeout-ms=N --scan-limit=N\n"
      "  --bloom-filter=on|off --sstable-block-size=N\n"
      "  --group-commit=on|off\n"
      "  --group-commit-max-entries=N\n"
      "  --group-commit-max-delay-us=N\n"
      "  --client-max-retries=N\n"
      "  --client-initial-retry-delay-ms=N\n"
      "  --client-max-retry-delay-ms=N\n"
      "  --client-reconnect=true|false\n"
      "  --output=text|json --result-file=PATH\n"
      "  --help\n";
}

std::string FormatOptions(const Options& options) {
  std::string endpoints;
  for (size_t index = 0; index < options.endpoints.size(); ++index) {
    if (index != 0) {
      endpoints += ",";
    }
    endpoints += FormatEndpoint(options.endpoints[index]);
  }
  std::ostringstream output;
  output
      << "target=" << TargetName(options.target) << '\n'
      << "endpoints=" << endpoints << '\n'
      << "server_config=" << options.server_config << '\n'
      << "data_root=" << options.data_root << '\n'
      << "fresh_data_dir=" << std::boolalpha << options.fresh_data_dir << '\n'
      << "workload=" << WorkloadName(options.workload) << '\n'
      << "read_mode=" << ReadModeName(options.read_mode) << '\n'
      << "read_ratio=" << options.read_ratio << '\n'
      << "key_distribution="
      << KeyDistributionName(options.key_distribution) << '\n'
      << "zipf_theta=" << std::setprecision(17) << kZipfTheta << '\n'
      << "threads=" << options.threads << '\n'
      << "warmup_ms=" << options.warmup_ms << '\n'
      << "duration_ms=" << options.duration_ms << '\n'
      << "request_timeout_ms=" << options.request_timeout_ms << '\n'
      << "key_space=" << options.key_space << '\n'
      << "key_size=" << options.key_size << '\n'
      << "scan_limit=" << options.scan_limit << '\n'
      << "value_size=" << options.value_size << '\n'
      << "preload_count=" << options.preload_count << '\n'
      << "repeat=" << options.repeat << '\n'
      << "seed=" << options.seed << '\n'
      << "client_max_retries=" << options.client_max_retries << '\n'
      << "client_tcp_initial_retry_delay_ms="
      << options.client_tcp_options.initial_retry_delay_ms << '\n'
      << "client_tcp_max_retry_delay_ms="
      << options.client_tcp_options.max_retry_delay_ms << '\n'
      << "client_tcp_reconnect=" << std::boolalpha
      << options.client_tcp_options.reconnect << '\n'
      << FormatServerRuntimeConfig(options.server_options);
  return output.str();
}

std::string FormatOptionsJsonFields(const Options& options) {
  std::ostringstream output;
  bool first = true;
  AppendJsonStringField(&output, "target", TargetName(options.target), &first);
  SeparateJsonField(&output, &first);
  output << "\"endpoints\":[";
  for (size_t index = 0; index < options.endpoints.size(); ++index) {
    if (index != 0) {
      output << ',';
    }
    output << JsonString(FormatEndpoint(options.endpoints[index]));
  }
  output << ']';
  AppendJsonStringField(
      &output, "server_config", options.server_config, &first);
  AppendJsonStringField(
      &output, "data_root", options.data_root, &first);
  AppendJsonBoolField(
      &output, "fresh_data_dir", options.fresh_data_dir, &first);
  AppendJsonStringField(
      &output, "workload", WorkloadName(options.workload), &first);
  AppendJsonStringField(
      &output, "read_mode", ReadModeName(options.read_mode), &first);
  AppendJsonField(&output, "read_ratio", options.read_ratio, &first);
  AppendJsonStringField(
      &output, "key_distribution",
      KeyDistributionName(options.key_distribution), &first);
  AppendJsonField(&output, "zipf_theta", kZipfTheta, &first);
  AppendJsonField(&output, "threads", options.threads, &first);
  AppendJsonField(&output, "warmup_ms", options.warmup_ms, &first);
  AppendJsonField(&output, "duration_ms", options.duration_ms, &first);
  AppendJsonField(
      &output, "request_timeout_ms", options.request_timeout_ms, &first);
  AppendJsonField(&output, "key_space", options.key_space, &first);
  AppendJsonField(&output, "key_size", options.key_size, &first);
  AppendJsonField(&output, "scan_limit", options.scan_limit, &first);
  AppendJsonField(&output, "value_size", options.value_size, &first);
  AppendJsonField(
      &output, "preload_count", options.preload_count, &first);
  AppendJsonField(&output, "repeat", options.repeat, &first);
  AppendJsonField(&output, "seed", options.seed, &first);
  AppendJsonField(
      &output, "client_max_retries", options.client_max_retries, &first);
  AppendJsonField(
      &output, "client_tcp_initial_retry_delay_ms",
      options.client_tcp_options.initial_retry_delay_ms, &first);
  AppendJsonField(
      &output, "client_tcp_max_retry_delay_ms",
      options.client_tcp_options.max_retry_delay_ms, &first);
  AppendJsonBoolField(
      &output, "client_tcp_reconnect",
      options.client_tcp_options.reconnect, &first);
  SeparateJsonField(&output, &first);
  output << "\"server_runtime\":{"
         << FormatServerRuntimeConfigJson(options.server_options)
         << '}';
  return output.str();
}

Status ParseOptions(int argc, char** argv, Options* options,
                    bool* help_requested) {
  if (options == nullptr || help_requested == nullptr) {
    return Status::InvalidArgument("benchmark option output is null");
  }
  Options parsed = *options;
  ServerOverrides overrides;
  *help_requested = false;

  for (int index = 1; index < argc; ++index) {
    if (argv[index] == nullptr) {
      return Status::InvalidArgument("benchmark argument is null");
    }
    const std::string_view argument(argv[index]);
    if (argument == "--help") {
      *help_requested = true;
      return Status::OK();
    }
    const size_t equals = argument.find('=');
    if (equals == std::string_view::npos) {
      return Status::InvalidArgument(
          "benchmark argument requires a value: " +
          std::string(argument));
    }
    const std::string_view name = argument.substr(0, equals);
    const std::string_view value = argument.substr(equals + 1);
    if (!StartsWith(name, "--")) {
      return Status::InvalidArgument(
          "benchmark option must start with --");
    }

    Status status;
    if (name == "--target") {
      status = ParseTarget(value, &parsed.target);
    } else if (name == "--endpoints") {
      status = ParseEndpoints(value, &parsed.endpoints);
    } else if (name == "--server-config") {
      parsed.server_config = std::string(value);
    } else if (name == "--data-root") {
      parsed.data_root = std::string(value);
    } else if (name == "--fresh-data-dir") {
      status = ParseBool(value, &parsed.fresh_data_dir);
    } else if (name == "--workload") {
      status = ParseWorkload(
          value, &parsed.workload, &parsed.read_mode);
    } else if (name == "--read-mode") {
      status = ParseReadMode(value, &parsed.read_mode);
    } else if (name == "--read-ratio") {
      status = ParseInteger(value, &parsed.read_ratio);
    } else if (name == "--key-distribution") {
      status = ParseKeyDistribution(value, &parsed.key_distribution);
    } else if (name == "--threads") {
      status = ParseInteger(value, &parsed.threads);
    } else if (name == "--warmup-ms") {
      status = ParseInteger(value, &parsed.warmup_ms);
    } else if (name == "--duration-ms") {
      status = ParseInteger(value, &parsed.duration_ms);
    } else if (name == "--request-timeout-ms") {
      status = ParseInteger(value, &parsed.request_timeout_ms);
    } else if (name == "--key-space") {
      status = ParseInteger(value, &parsed.key_space);
    } else if (name == "--key-size") {
      status = ParseInteger(value, &parsed.key_size);
    } else if (name == "--scan-limit") {
      status = ParseInteger(value, &parsed.scan_limit);
    } else if (name == "--value-size") {
      status = ParseInteger(value, &parsed.value_size);
    } else if (name == "--preload-count") {
      status = ParseInteger(value, &parsed.preload_count);
    } else if (name == "--repeat") {
      status = ParseInteger(value, &parsed.repeat);
    } else if (name == "--seed") {
      status = ParseInteger(value, &parsed.seed);
    } else if (name == "--bloom-filter") {
      overrides.has_bloom_filter = true;
      status = ParseBool(value, &overrides.enable_bloom_filter);
    } else if (name == "--sstable-block-size") {
      overrides.has_sstable_block_size = true;
      status = ParseInteger(value, &overrides.sstable_block_size);
    } else if (name == "--group-commit") {
      overrides.has_group_commit = true;
      status = ParseBool(value, &overrides.group_commit_enabled);
    } else if (name == "--group-commit-max-entries") {
      overrides.has_group_entries = true;
      status = ParseInteger(value, &overrides.group_commit_max_entries);
    } else if (name == "--group-commit-max-delay-us") {
      overrides.has_group_delay = true;
      status = ParseInteger(value, &overrides.group_commit_max_delay_us);
    } else if (name == "--client-max-retries") {
      status = ParseInteger(value, &parsed.client_max_retries);
    } else if (name == "--client-initial-retry-delay-ms") {
      status = ParseInteger(
          value, &parsed.client_tcp_options.initial_retry_delay_ms);
    } else if (name == "--client-max-retry-delay-ms") {
      status = ParseInteger(
          value, &parsed.client_tcp_options.max_retry_delay_ms);
    } else if (name == "--client-reconnect") {
      status = ParseBool(value, &parsed.client_tcp_options.reconnect);
    } else if (name == "--output") {
      status = ParseOutputFormat(value, &parsed.output);
    } else if (name == "--result-file") {
      parsed.result_file = std::string(value);
    } else {
      return Status::InvalidArgument(
          "unknown benchmark option: " + std::string(name));
    }
    if (!status.ok()) {
      return status;
    }
  }

  if (!parsed.server_config.empty()) {
    Status status = LoadServerRuntimeConfig(
        parsed.server_config, &parsed.server_options);
    if (!status.ok()) {
      return status;
    }
  }
  ApplyServerOverrides(overrides, &parsed.server_options);
  Status status = ValidateOptions(parsed);
  if (!status.ok()) {
    return status;
  }
  *options = std::move(parsed);
  return Status::OK();
}

LatencySummary SummarizeLatencies(
    std::vector<uint64_t> latencies_ns, uint64_t failures,
    uint64_t elapsed_ns) {
  LatencySummary summary;
  summary.completed = latencies_ns.size();
  summary.failed = failures;
  if (!latencies_ns.empty()) {
    std::sort(latencies_ns.begin(), latencies_ns.end());
    summary.min_ns = latencies_ns.front();
    summary.max_ns = latencies_ns.back();
    long double total = 0;
    for (uint64_t latency : latencies_ns) {
      total += static_cast<long double>(latency);
    }
    summary.mean_ns = static_cast<uint64_t>(
        std::llround(total / latencies_ns.size()));
    summary.p50_ns = Percentile(latencies_ns, 5000);
    summary.p99_ns = Percentile(latencies_ns, 9900);
    summary.p999_ns = Percentile(latencies_ns, 9990);
  }
  if (elapsed_ns != 0) {
    summary.qps =
        static_cast<double>(summary.completed) * 1e9 /
        static_cast<double>(elapsed_ns);
  }
  return summary;
}

std::string MakeBenchmarkKey(
    uint64_t ordinal, uint32_t key_space, size_t key_size,
    bool missing) {
  if (key_space == 0 || ordinal >= key_space || key_size < 2) {
    return {};
  }
  const std::string digits = std::to_string(ordinal);
  if (key_size < digits.size() + 1) {
    return {};
  }
  std::string key(key_size, '0');
  key[0] = missing ? 'm' : 'k';
  std::copy(
      digits.begin(), digits.end(),
      key.begin() + static_cast<std::ptrdiff_t>(key_size - digits.size()));
  return key;
}

KeySelector::KeySelector(
    KeyDistribution distribution, uint32_t key_space,
    size_t key_size, bool missing, uint64_t seed)
    : distribution_(distribution),
      key_space_(key_space),
      key_size_(key_size),
      missing_(missing),
      next_ordinal_(key_space == 0 ? 0 : seed % key_space),
      random_(seed) {
  if (distribution_ == KeyDistribution::kZipf && key_space_ != 0) {
    zipf_cumulative_.reserve(key_space_);
    long double total = 0;
    for (uint32_t index = 0; index < key_space_; ++index) {
      total += 1.0L / std::pow(static_cast<long double>(index + 1),
                              kZipfTheta);
      zipf_cumulative_.push_back(total);
    }
  }
}

std::string KeySelector::Next() {
  uint64_t ordinal = 0;
  switch (distribution_) {
    case KeyDistribution::kSequential:
      ordinal = next_ordinal_;
      next_ordinal_ = (next_ordinal_ + 1) % key_space_;
      break;
    case KeyDistribution::kUniform: {
      std::uniform_int_distribution<uint32_t> distribution(
          0, key_space_ - 1);
      ordinal = distribution(random_);
      break;
    }
    case KeyDistribution::kZipf: {
      std::uniform_real_distribution<long double> distribution(
          0.0L, zipf_cumulative_.back());
      const long double target = distribution(random_);
      const auto iterator = std::lower_bound(
          zipf_cumulative_.begin(), zipf_cumulative_.end(), target);
      ordinal = static_cast<uint64_t>(
          std::min<size_t>(
              static_cast<size_t>(iterator - zipf_cumulative_.begin()),
              zipf_cumulative_.size() - 1));
      break;
    }
  }
  return MakeBenchmarkKey(
      ordinal, key_space_, key_size_, missing_);
}

EnvironmentInfo CaptureEnvironment() {
  EnvironmentInfo info;
#ifdef RAFTKV_GIT_COMMIT
  info.git_commit = RAFTKV_GIT_COMMIT;
#else
  info.git_commit = "unknown";
#endif
#ifdef RAFTKV_BUILD_TYPE
  info.build_type = RAFTKV_BUILD_TYPE;
#else
  info.build_type = "unknown";
#endif
  info.compiler =
      std::string("gcc ") + std::to_string(__GNUC__) + "." +
      std::to_string(__GNUC_MINOR__);
  char host[256] = {};
  if (::gethostname(host, sizeof(host) - 1) == 0) {
    info.host = host;
  }
  struct utsname kernel {};
  if (::uname(&kernel) == 0) {
    info.kernel = std::string(kernel.sysname) + " " + kernel.release;
  }
  const long cpus = ::sysconf(_SC_NPROCESSORS_ONLN);
  info.cpu_count = cpus > 0 ? static_cast<uint64_t>(cpus) : 0;
  return info;
}

AggregateSummary AggregateTrials(
    const std::vector<TrialResult>& trials) {
  AggregateSummary summary;
  summary.trials = trials.size();
  std::vector<double> qps;
  std::vector<uint64_t> p50;
  std::vector<uint64_t> p99;
  std::vector<uint64_t> p999;
  for (const TrialResult& trial : trials) {
    qps.push_back(trial.latency.qps);
    p50.push_back(trial.latency.p50_ns);
    p99.push_back(trial.latency.p99_ns);
    p999.push_back(trial.latency.p999_ns);
  }
  if (!qps.empty()) {
    summary.median_qps = MedianDouble(qps);
    summary.median_p50_ns = Median(p50);
    summary.median_p99_ns = Median(p99);
    summary.median_p999_ns = Median(p999);
    const auto range = std::minmax_element(qps.begin(), qps.end());
    summary.min_qps = *range.first;
    summary.max_qps = *range.second;
  }
  return summary;
}

std::string FormatResultText(
    const Options& options, const BenchmarkResult& result) {
  std::ostringstream output;
  output << "config:\n" << FormatOptions(options)
         << "success=" << std::boolalpha << result.success << '\n'
         << "message=" << result.message << '\n';
  for (const TrialResult& trial : result.trials) {
    output << "trial=" << trial.name
           << " data_dir=" << trial.data_directory
           << " completed=" << trial.latency.completed
           << " failed=" << trial.latency.failed
           << " qps=" << std::setprecision(12) << trial.latency.qps
           << " p50_ns=" << trial.latency.p50_ns
           << " p99_ns=" << trial.latency.p99_ns
           << " p999_ns=" << trial.latency.p999_ns
           << " min_ns=" << trial.latency.min_ns
           << " mean_ns=" << trial.latency.mean_ns
           << " max_ns=" << trial.latency.max_ns
           << " elapsed_ns=" << trial.elapsed_ns
           << " message=" << trial.message << '\n';
    for (const FailureCount& failure : trial.failures) {
      output << "failure trial=" << trial.name
             << " code=" << static_cast<int>(failure.code)
             << " count=" << failure.count << '\n';
    }
  }
  output << "aggregate trials=" << result.aggregate.trials
         << " median_qps=" << result.aggregate.median_qps
         << " median_p50_ns=" << result.aggregate.median_p50_ns
         << " median_p99_ns=" << result.aggregate.median_p99_ns
         << " median_p999_ns=" << result.aggregate.median_p999_ns
         << " min_qps=" << result.aggregate.min_qps
         << " max_qps=" << result.aggregate.max_qps << '\n';
  return output.str();
}

std::string FormatResultJson(
    const Options& options, const BenchmarkResult& result) {
  std::ostringstream output;
  output << '{';
  bool first = true;
  AppendJsonField(&output, "schema_version", 1, &first);
  SeparateJsonField(&output, &first);
  output << "\"environment\":{";
  bool env_first = true;
  AppendJsonStringField(
      &output, "git_commit", result.environment.git_commit, &env_first);
  AppendJsonStringField(
      &output, "build_type", result.environment.build_type, &env_first);
  AppendJsonStringField(
      &output, "compiler", result.environment.compiler, &env_first);
  AppendJsonStringField(
      &output, "host", result.environment.host, &env_first);
  AppendJsonStringField(
      &output, "kernel", result.environment.kernel, &env_first);
  AppendJsonField(
      &output, "cpu_count", result.environment.cpu_count, &env_first);
  output << '}';
  SeparateJsonField(&output, &first);
  output << "\"run_config\":{" << FormatOptionsJsonFields(options) << '}';
  SeparateJsonField(&output, &first);
  output << "\"trials\":[";
  for (size_t index = 0; index < result.trials.size(); ++index) {
    if (index != 0) {
      output << ',';
    }
    const TrialResult& trial = result.trials[index];
    output << '{';
    bool trial_first = true;
    AppendJsonStringField(&output, "name", trial.name, &trial_first);
    AppendJsonStringField(
        &output, "data_directory", trial.data_directory, &trial_first);
    AppendJsonField(
        &output, "started_unix_ms", trial.started_unix_ms, &trial_first);
    AppendJsonField(
        &output, "elapsed_ns", trial.elapsed_ns, &trial_first);
    AppendJsonField(
        &output, "completed", trial.latency.completed, &trial_first);
    AppendJsonField(
        &output, "failed", trial.latency.failed, &trial_first);
    AppendJsonField(&output, "qps", trial.latency.qps, &trial_first);
    AppendJsonField(
        &output, "p50_ns", trial.latency.p50_ns, &trial_first);
    AppendJsonField(
        &output, "p99_ns", trial.latency.p99_ns, &trial_first);
    AppendJsonField(
        &output, "p999_ns", trial.latency.p999_ns, &trial_first);
    AppendJsonStringField(
        &output, "message", trial.message, &trial_first);
    SeparateJsonField(&output, &trial_first);
    output << "\"failures\":[";
    for (size_t failure_index = 0;
         failure_index < trial.failures.size(); ++failure_index) {
      if (failure_index != 0) {
        output << ',';
      }
      output << "{\"code\":"
             << static_cast<int>(trial.failures[failure_index].code)
             << ",\"count\":"
             << trial.failures[failure_index].count << '}';
    }
    output << "]}";
  }
  output << ']';
  SeparateJsonField(&output, &first);
  output << "\"aggregate\":{";
  bool aggregate_first = true;
  AppendJsonField(
      &output, "trials", result.aggregate.trials, &aggregate_first);
  AppendJsonField(
      &output, "median_qps", result.aggregate.median_qps,
      &aggregate_first);
  AppendJsonField(
      &output, "median_p50_ns", result.aggregate.median_p50_ns,
      &aggregate_first);
  AppendJsonField(
      &output, "median_p99_ns", result.aggregate.median_p99_ns,
      &aggregate_first);
  AppendJsonField(
      &output, "median_p999_ns", result.aggregate.median_p999_ns,
      &aggregate_first);
  AppendJsonField(
      &output, "min_qps", result.aggregate.min_qps, &aggregate_first);
  AppendJsonField(
      &output, "max_qps", result.aggregate.max_qps, &aggregate_first);
  output << '}';
  AppendJsonBoolField(&output, "success", result.success, &first);
  AppendJsonStringField(&output, "message", result.message, &first);
  output << '}';
  return output.str();
}

Status WriteResultFile(
    const std::string& path, const std::string& contents) {
  if (path.empty()) {
    return Status::InvalidArgument("result file path is empty");
  }
  const std::filesystem::path target(path);
  const std::filesystem::path temporary =
      target.string() + ".tmp-" + std::to_string(::getpid());
  {
    std::ofstream output(
        temporary, std::ios::binary | std::ios::trunc);
    if (!output) {
      return Status::IOError(
          "cannot open benchmark result file: " + path);
    }
    output.write(
        contents.data(), static_cast<std::streamsize>(contents.size()));
    output.flush();
    if (!output) {
      return Status::IOError(
          "cannot write benchmark result file: " + path);
    }
  }
  std::error_code error;
  std::filesystem::rename(temporary, target, error);
  if (error) {
    std::filesystem::remove(temporary, error);
    return Status::IOError(
        "cannot publish benchmark result file: " + path);
  }
  return Status::OK();
}

}  // namespace benchmark
}  // namespace raftkv
