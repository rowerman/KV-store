#include "raftkv/server/server_config.h"

#include <gtest/gtest.h>

#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <stdexcept>
#include <string>

namespace raftkv {
namespace {

class TempConfig {
 public:
  explicit TempConfig(const std::string& contents) {
    char pattern[] = "/tmp/raftkv-server-config-XXXXXX";
    const char* created = ::mkdtemp(pattern);
    if (created == nullptr) {
      throw std::runtime_error("mkdtemp failed");
    }
    directory_ = created;
    path_ = directory_ + "/server.conf";
    std::ofstream output(path_);
    output << contents;
  }

  ~TempConfig() {
    std::error_code error;
    std::filesystem::remove_all(directory_, error);
  }

  const std::string& path() const { return path_; }

 private:
  std::string directory_;
  std::string path_;
};

std::string ValidConfig() {
  return
      "rpc_io_threads=2\n"
      "raft_rpc_timeout_ms=900\n"
      "server_tcp.initial_retry_delay_ms=10\n"
      "server_tcp.max_retry_delay_ms=80\n"
      "server_tcp.reconnect=true\n"
      "raft.tick_interval_ms=5\n"
      "raft.heartbeat_interval_ms=20\n"
      "raft.election_timeout_min_ms=100\n"
      "raft.election_timeout_max_ms=200\n"
      "raft.read_index_timeout_ms=700\n"
      "raft.raft_log_read_timeout_ms=800\n"
      "raft.snapshot_threshold_entries=5000\n"
      "raft.snapshot_chunk_size_bytes=65536\n"
      "raft.random_seed=42\n"
      "raft.group_commit_enabled=true\n"
      "raft.group_commit_max_entries=16\n"
      "raft.group_commit_max_delay_us=300\n"
      "raft_log.segment_size=1048576\n"
      "raft_log.max_entry_payload_size=1048576\n"
      "storage.memtable_size_limit=131072\n"
      "storage.block_cache_capacity=4194304\n"
      "storage.max_immutable_memtables=3\n"
      "storage.enable_bloom_filter=false\n"
      "storage.sstable_block_size=8192\n";
}

TEST(ServerConfigTest, LoadsAllRuntimeFieldsAndPreservesTopology) {
  TempConfig config(ValidConfig());
  KVServerOptions options;
  options.local_node = RaftPeerAddress{1, "127.0.0.1", 9001};
  options.data_directory = "/tmp/data";

  const Status status =
      LoadServerRuntimeConfig(config.path(), &options);

  ASSERT_TRUE(status.ok()) << status.ToString();
  EXPECT_EQ(options.local_node.node_id, 1U);
  EXPECT_EQ(options.local_node.port, 9001);
  EXPECT_EQ(options.data_directory, "/tmp/data");
  EXPECT_EQ(options.rpc_io_threads, 2);
  EXPECT_EQ(options.raft_options.read_index_timeout_ms, 700U);
  EXPECT_EQ(options.raft_options.raft_log_read_timeout_ms, 800U);
  EXPECT_TRUE(options.raft_options.group_commit_enabled);
  EXPECT_EQ(options.raft_options.group_commit_max_entries, 16U);
  EXPECT_FALSE(options.storage_options.enable_bloom_filter);
  EXPECT_EQ(options.storage_options.sstable_block_size, 8192U);
}

TEST(ServerConfigTest, RejectsMissingDuplicateUnknownAndInvalidFields) {
  KVServerOptions options;
  TempConfig missing(
      "rpc_io_threads=1\n"
      "raft.tick_interval_ms=5\n");
  EXPECT_EQ(
      LoadServerRuntimeConfig(missing.path(), &options).code(),
      Code::kInvalidArgument);

  TempConfig duplicate(
      ValidConfig() + "rpc_io_threads=3\n");
  EXPECT_EQ(
      LoadServerRuntimeConfig(duplicate.path(), &options).code(),
      Code::kInvalidArgument);

  TempConfig unknown(ValidConfig() + "unknown=1\n");
  EXPECT_EQ(
      LoadServerRuntimeConfig(unknown.path(), &options).code(),
      Code::kInvalidArgument);

  std::string invalid = ValidConfig();
  const std::string expected = "raft.tick_interval_ms=5";
  invalid.replace(
      invalid.find(expected), expected.size(),
      "raft.tick_interval_ms=0");
  TempConfig invalid_config(invalid);
  EXPECT_EQ(
      LoadServerRuntimeConfig(invalid_config.path(), &options).code(),
      Code::kInvalidArgument);
}

TEST(ServerConfigTest, TextAndJsonContainTheSameFields) {
  KVServerOptions options;
  const std::string text = FormatServerRuntimeConfig(options);
  const std::string json =
      FormatServerRuntimeConfigJson(options);
  EXPECT_NE(text.find("rpc_io_threads="), std::string::npos);
  EXPECT_NE(
      text.find("raft.raft_log_read_timeout_ms="),
      std::string::npos);
  EXPECT_NE(json.find("\"rpc_io_threads\":"), std::string::npos);
  EXPECT_NE(
      json.find("\"raft_log_read_timeout_ms\":"),
      std::string::npos);
}

}  // namespace
}  // namespace raftkv
