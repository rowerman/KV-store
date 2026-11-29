#include "raftkv/server/server_config.h"

#include <charconv>
#include <fstream>
#include <sstream>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>

namespace raftkv {
namespace {

using Values = std::unordered_map<std::string, std::string>;

std::string_view Trim(std::string_view value) {
  const size_t begin = value.find_first_not_of(" \t\r");
  if (begin == std::string_view::npos) {
    return {};
  }
  const size_t end = value.find_last_not_of(" \t\r");
  return value.substr(begin, end - begin + 1);
}

template <typename Integer>
Status ParseInteger(
    std::string_view text, Integer* output) {
  if (output == nullptr || text.empty()) {
    return Status::InvalidArgument("server config integer is empty");
  }
  Integer parsed = 0;
  const auto result =
      std::from_chars(text.data(), text.data() + text.size(), parsed);
  if (result.ec != std::errc() ||
      result.ptr != text.data() + text.size()) {
    return Status::InvalidArgument(
        "server config integer is invalid: " + std::string(text));
  }
  *output = parsed;
  return Status::OK();
}

Status ParseBool(std::string_view text, bool* output) {
  if (output == nullptr) {
    return Status::InvalidArgument("server config bool output is null");
  }
  if (text == "true" || text == "1") {
    *output = true;
    return Status::OK();
  }
  if (text == "false" || text == "0") {
    *output = false;
    return Status::OK();
  }
  return Status::InvalidArgument(
      "server config bool is invalid: " + std::string(text));
}

Status Take(
    Values* values, const char* key, std::string* output) {
  if (values == nullptr || key == nullptr || output == nullptr) {
    return Status::InvalidArgument("server config lookup is null");
  }
  const auto iterator = values->find(key);
  if (iterator == values->end()) {
    return Status::InvalidArgument(
        std::string("server config key is missing: ") + key);
  }
  *output = iterator->second;
  values->erase(iterator);
  return Status::OK();
}

template <typename Integer>
Status TakeInteger(
    Values* values, const char* key, Integer* output) {
  std::string text;
  Status status = Take(values, key, &text);
  return status.ok() ? ParseInteger(text, output) : status;
}

Status TakeBool(
    Values* values, const char* key, bool* output) {
  std::string text;
  Status status = Take(values, key, &text);
  return status.ok() ? ParseBool(text, output) : status;
}

Status ParseValues(std::istream& input, Values* values) {
  if (values == nullptr) {
    return Status::InvalidArgument("server config output is null");
  }
  std::string line;
  size_t line_number = 0;
  while (std::getline(input, line)) {
    ++line_number;
    const std::string_view trimmed = Trim(line);
    if (trimmed.empty() || trimmed.front() == '#') {
      continue;
    }
    const size_t separator = trimmed.find('=');
    if (separator == std::string_view::npos) {
      return Status::InvalidArgument(
          "server config line has no '=': " +
          std::to_string(line_number));
    }
    const std::string key(Trim(trimmed.substr(0, separator)));
    const std::string_view value = Trim(trimmed.substr(separator + 1));
    if (key.empty() || value.empty()) {
      return Status::InvalidArgument(
          "server config key or value is empty: " +
          std::to_string(line_number));
    }
    if (!values->emplace(key, std::string(value)).second) {
      return Status::InvalidArgument(
          "server config key is duplicated: " + key);
    }
  }
  if (!input.eof()) {
    return Status::IOError("failed while reading server config");
  }
  return Status::OK();
}

std::string JsonString(std::string_view value) {
  std::string output;
  output.push_back('"');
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

template <typename T>
void AppendField(
    std::ostringstream* output, const char* name, T value,
    bool* first) {
  if (!*first) {
    *output << ',';
  }
  *first = false;
  *output << JsonString(name) << ':' << value;
}

void AppendBoolField(
    std::ostringstream* output, const char* name, bool value,
    bool* first) {
  AppendField(output, name, value ? "true" : "false", first);
}

}  // namespace

Status LoadServerRuntimeConfig(
    const std::string& path, KVServerOptions* options) {
  if (path.empty() || options == nullptr) {
    return Status::InvalidArgument(
        "server config path or options is empty");
  }
  std::ifstream input(path);
  if (!input) {
    return Status::IOError("cannot open server config: " + path);
  }

  Values values;
  Status status = ParseValues(input, &values);
  if (!status.ok()) {
    return status;
  }

  KVServerOptions parsed = *options;
  RaftNodeOptions& raft = parsed.raft_options;
  RaftLogOptions& log = parsed.raft_log_options;
  LSMTOptions& storage = parsed.storage_options;

  status = TakeInteger(&values, "rpc_io_threads", &parsed.rpc_io_threads);
  if (status.ok()) {
    status = TakeInteger(
        &values, "raft_rpc_timeout_ms", &parsed.raft_rpc_timeout_ms);
  }
  if (status.ok()) {
    status = TakeInteger(
        &values, "server_tcp.initial_retry_delay_ms",
        &parsed.tcp_client_options.initial_retry_delay_ms);
  }
  if (status.ok()) {
    status = TakeInteger(
        &values, "server_tcp.max_retry_delay_ms",
        &parsed.tcp_client_options.max_retry_delay_ms);
  }
  if (status.ok()) {
    status = TakeBool(
        &values, "server_tcp.reconnect",
        &parsed.tcp_client_options.reconnect);
  }
  if (status.ok()) {
    status = TakeInteger(
        &values, "raft.tick_interval_ms", &raft.tick_interval_ms);
  }
  if (status.ok()) {
    status = TakeInteger(
        &values, "raft.heartbeat_interval_ms",
        &raft.heartbeat_interval_ms);
  }
  if (status.ok()) {
    status = TakeInteger(
        &values, "raft.election_timeout_min_ms",
        &raft.election_timeout_min_ms);
  }
  if (status.ok()) {
    status = TakeInteger(
        &values, "raft.election_timeout_max_ms",
        &raft.election_timeout_max_ms);
  }
  if (status.ok()) {
    status = TakeInteger(
        &values, "raft.read_index_timeout_ms",
        &raft.read_index_timeout_ms);
  }
  if (status.ok()) {
    status = TakeInteger(
        &values, "raft.raft_log_read_timeout_ms",
        &raft.raft_log_read_timeout_ms);
  }
  if (status.ok()) {
    status = TakeInteger(
        &values, "raft.snapshot_threshold_entries",
        &raft.snapshot_threshold_entries);
  }
  if (status.ok()) {
    status = TakeInteger(
        &values, "raft.snapshot_chunk_size_bytes",
        &raft.snapshot_chunk_size_bytes);
  }
  if (status.ok()) {
    status = TakeInteger(
        &values, "raft.random_seed", &raft.random_seed);
  }
  if (status.ok()) {
    status = TakeBool(
        &values, "raft.group_commit_enabled",
        &raft.group_commit_enabled);
  }
  if (status.ok()) {
    status = TakeInteger(
        &values, "raft.group_commit_max_entries",
        &raft.group_commit_max_entries);
  }
  if (status.ok()) {
    status = TakeInteger(
        &values, "raft.group_commit_max_delay_us",
        &raft.group_commit_max_delay_us);
  }
  if (status.ok()) {
    status = TakeInteger(
        &values, "raft_log.segment_size", &log.segment_size);
  }
  if (status.ok()) {
    status = TakeInteger(
        &values, "raft_log.max_entry_payload_size",
        &log.max_entry_payload_size);
  }
  if (status.ok()) {
    status = TakeInteger(
        &values, "storage.memtable_size_limit",
        &storage.memtable_size_limit);
  }
  if (status.ok()) {
    status = TakeInteger(
        &values, "storage.block_cache_capacity",
        &storage.block_cache_capacity);
  }
  if (status.ok()) {
    status = TakeInteger(
        &values, "storage.max_immutable_memtables",
        &storage.max_immutable_memtables);
  }
  if (status.ok()) {
    status = TakeBool(
        &values, "storage.enable_bloom_filter",
        &storage.enable_bloom_filter);
  }
  if (status.ok()) {
    status = TakeInteger(
        &values, "storage.sstable_block_size",
        &storage.sstable_block_size);
  }
  if (!status.ok()) {
    return status;
  }
  if (!values.empty()) {
    return Status::InvalidArgument(
        "server config has unknown key: " + values.begin()->first);
  }
  if (parsed.rpc_io_threads < 0 ||
      parsed.raft_rpc_timeout_ms == 0 ||
      parsed.tcp_client_options.initial_retry_delay_ms == 0 ||
      parsed.tcp_client_options.max_retry_delay_ms <
          parsed.tcp_client_options.initial_retry_delay_ms ||
      raft.tick_interval_ms == 0 ||
      raft.heartbeat_interval_ms == 0 ||
      raft.election_timeout_min_ms == 0 ||
      raft.election_timeout_max_ms <
          raft.election_timeout_min_ms ||
      raft.read_index_timeout_ms == 0 ||
      raft.raft_log_read_timeout_ms == 0 ||
      raft.snapshot_threshold_entries == 0 ||
      raft.snapshot_chunk_size_bytes == 0 ||
      raft.group_commit_max_entries == 0 ||
      raft.group_commit_max_delay_us == 0 ||
      log.segment_size == 0 ||
      log.max_entry_payload_size == 0 ||
      storage.memtable_size_limit == 0 ||
      storage.block_cache_capacity == 0 ||
      storage.max_immutable_memtables == 0 ||
      storage.sstable_block_size == 0 ||
      storage.sstable_block_size > kSSTableMaxBlockSize) {
    return Status::InvalidArgument("server config value is invalid");
  }

  *options = std::move(parsed);
  return Status::OK();
}

std::string FormatServerRuntimeConfig(
    const KVServerOptions& options) {
  const RaftNodeOptions& raft = options.raft_options;
  const RaftLogOptions& log = options.raft_log_options;
  const LSMTOptions& storage = options.storage_options;
  std::ostringstream output;
  output
      << "rpc_io_threads=" << options.rpc_io_threads << '\n'
      << "raft_rpc_timeout_ms=" << options.raft_rpc_timeout_ms << '\n'
      << "server_tcp.initial_retry_delay_ms="
      << options.tcp_client_options.initial_retry_delay_ms << '\n'
      << "server_tcp.max_retry_delay_ms="
      << options.tcp_client_options.max_retry_delay_ms << '\n'
      << "server_tcp.reconnect="
      << (options.tcp_client_options.reconnect ? "true" : "false")
      << '\n'
      << "raft.tick_interval_ms=" << raft.tick_interval_ms << '\n'
      << "raft.heartbeat_interval_ms=" << raft.heartbeat_interval_ms
      << '\n'
      << "raft.election_timeout_min_ms="
      << raft.election_timeout_min_ms << '\n'
      << "raft.election_timeout_max_ms="
      << raft.election_timeout_max_ms << '\n'
      << "raft.read_index_timeout_ms="
      << raft.read_index_timeout_ms << '\n'
      << "raft.raft_log_read_timeout_ms="
      << raft.raft_log_read_timeout_ms << '\n'
      << "raft.snapshot_threshold_entries="
      << raft.snapshot_threshold_entries << '\n'
      << "raft.snapshot_chunk_size_bytes="
      << raft.snapshot_chunk_size_bytes << '\n'
      << "raft.random_seed=" << raft.random_seed << '\n'
      << "raft.group_commit_enabled="
      << (raft.group_commit_enabled ? "true" : "false") << '\n'
      << "raft.group_commit_max_entries="
      << raft.group_commit_max_entries << '\n'
      << "raft.group_commit_max_delay_us="
      << raft.group_commit_max_delay_us << '\n'
      << "raft_log.segment_size=" << log.segment_size << '\n'
      << "raft_log.max_entry_payload_size="
      << log.max_entry_payload_size << '\n'
      << "storage.memtable_size_limit="
      << storage.memtable_size_limit << '\n'
      << "storage.block_cache_capacity="
      << storage.block_cache_capacity << '\n'
      << "storage.max_immutable_memtables="
      << storage.max_immutable_memtables << '\n'
      << "storage.enable_bloom_filter="
      << (storage.enable_bloom_filter ? "true" : "false") << '\n'
      << "storage.sstable_block_size="
      << storage.sstable_block_size << '\n';
  return output.str();
}

std::string FormatServerRuntimeConfigJson(
    const KVServerOptions& options) {
  const RaftNodeOptions& raft = options.raft_options;
  const RaftLogOptions& log = options.raft_log_options;
  const LSMTOptions& storage = options.storage_options;
  std::ostringstream output;
  bool first = true;
  AppendField(&output, "rpc_io_threads", options.rpc_io_threads, &first);
  AppendField(
      &output, "raft_rpc_timeout_ms",
      options.raft_rpc_timeout_ms, &first);
  AppendField(
      &output, "server_tcp_initial_retry_delay_ms",
      options.tcp_client_options.initial_retry_delay_ms, &first);
  AppendField(
      &output, "server_tcp_max_retry_delay_ms",
      options.tcp_client_options.max_retry_delay_ms, &first);
  AppendBoolField(
      &output, "server_tcp_reconnect",
      options.tcp_client_options.reconnect, &first);
  AppendField(&output, "tick_interval_ms", raft.tick_interval_ms, &first);
  AppendField(
      &output, "heartbeat_interval_ms",
      raft.heartbeat_interval_ms, &first);
  AppendField(
      &output, "election_timeout_min_ms",
      raft.election_timeout_min_ms, &first);
  AppendField(
      &output, "election_timeout_max_ms",
      raft.election_timeout_max_ms, &first);
  AppendField(
      &output, "read_index_timeout_ms",
      raft.read_index_timeout_ms, &first);
  AppendField(
      &output, "raft_log_read_timeout_ms",
      raft.raft_log_read_timeout_ms, &first);
  AppendField(
      &output, "snapshot_threshold_entries",
      raft.snapshot_threshold_entries, &first);
  AppendField(
      &output, "snapshot_chunk_size_bytes",
      raft.snapshot_chunk_size_bytes, &first);
  AppendField(&output, "raft_random_seed", raft.random_seed, &first);
  AppendBoolField(
      &output, "group_commit_enabled",
      raft.group_commit_enabled, &first);
  AppendField(
      &output, "group_commit_max_entries",
      raft.group_commit_max_entries, &first);
  AppendField(
      &output, "group_commit_max_delay_us",
      raft.group_commit_max_delay_us, &first);
  AppendField(
      &output, "raft_log_segment_size", log.segment_size, &first);
  AppendField(
      &output, "raft_log_max_entry_payload_size",
      log.max_entry_payload_size, &first);
  AppendField(
      &output, "memtable_size_limit",
      storage.memtable_size_limit, &first);
  AppendField(
      &output, "block_cache_capacity",
      storage.block_cache_capacity, &first);
  AppendField(
      &output, "max_immutable_memtables",
      storage.max_immutable_memtables, &first);
  AppendBoolField(
      &output, "enable_bloom_filter",
      storage.enable_bloom_filter, &first);
  AppendField(
      &output, "sstable_block_size",
      storage.sstable_block_size, &first);
  return output.str();
}

}  // namespace raftkv
