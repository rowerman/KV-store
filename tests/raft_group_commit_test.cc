#include "raftkv/raft/raft_node.h"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <functional>
#include <memory>
#include <stdexcept>
#include <string>
#include <system_error>
#include <thread>
#include <utility>

#include "chaos/sim_transport.h"

namespace raftkv {
namespace {

using testing::SimNetwork;
using testing::SimTransport;
using namespace std::chrono_literals;

class TempDir {
 public:
  TempDir() {
    char pattern[] = "/tmp/raftkv-group-commit-XXXXXX";
    const char* created = ::mkdtemp(pattern);
    if (created == nullptr) {
      throw std::runtime_error("mkdtemp failed");
    }
    path_ = created;
  }

  ~TempDir() {
    std::error_code error;
    std::filesystem::remove_all(path_, error);
  }

  const std::string& path() const { return path_; }

 private:
  std::string path_;
};

bool WaitUntil(
    const std::function<bool()>& predicate,
    std::chrono::milliseconds timeout = 2s) {
  const auto deadline = std::chrono::steady_clock::now() + timeout;
  while (std::chrono::steady_clock::now() < deadline) {
    if (predicate()) {
      return true;
    }
    std::this_thread::sleep_for(1ms);
  }
  return predicate();
}

RaftNodeOptions NodeOptions(
    uint64_t max_entries, uint64_t delay_us) {
  RaftNodeOptions options;
  options.node_id = 1;
  options.tick_interval_ms = 5;
  options.heartbeat_interval_ms = 10;
  options.election_timeout_min_ms = 30;
  options.election_timeout_max_ms = 60;
  options.random_seed = 7;
  options.group_commit_enabled = true;
  options.group_commit_max_entries =
      static_cast<uint32_t>(max_entries);
  options.group_commit_max_delay_us = delay_us;
  return options;
}

Status CreateLeader(
    const std::string& directory, RaftNodeOptions options,
    std::shared_ptr<SimNetwork> network,
    std::unique_ptr<RaftNode>* node) {
  std::unique_ptr<RaftLog> log;
  Status status = RaftLog::Open(directory, &log);
  if (!status.ok()) {
    return status;
  }
  auto transport =
      std::make_unique<SimTransport>(std::move(network), 1);
  status = RaftNode::Create(
      std::move(options), std::move(transport),
      std::move(log), node);
  if (!status.ok()) {
    return status;
  }
  status = (*node)->Start();
  if (!status.ok()) {
    return status;
  }
  if (!WaitUntil([&] {
        return (*node)->GetStatus().role == Role::kLeader;
      })) {
    return Status::Timeout("node did not become leader");
  }
  return Status::OK();
}

TEST(RaftGroupCommitTest, WaitsForMaxDelayBeforeFlush) {
  TempDir directory;
  auto network = std::make_shared<SimNetwork>(7);
  std::unique_ptr<RaftNode> node;
  ASSERT_TRUE(
      CreateLeader(
          directory.path(), NodeOptions(64, 150000),
          network, &node)
          .ok());
  const uint64_t before = node->GetStatus().last_log_index;
  std::atomic<int> calls{0};
  ASSERT_TRUE(node->PostEvent(ProposeEvent{
      "delayed",
      [&](Status status) {
        EXPECT_TRUE(status.ok()) << status.ToString();
        ++calls;
      }}).ok());

  std::this_thread::sleep_for(40ms);
  EXPECT_EQ(calls.load(), 0);
  EXPECT_EQ(node->GetStatus().last_log_index, before);
  EXPECT_TRUE(WaitUntil([&] { return calls.load() == 1; }));
  EXPECT_TRUE(node->Stop().ok());
}

TEST(RaftGroupCommitTest, MaxEntriesTriggersImmediateFlush) {
  TempDir directory;
  auto network = std::make_shared<SimNetwork>(7);
  std::unique_ptr<RaftNode> node;
  ASSERT_TRUE(
      CreateLeader(
          directory.path(), NodeOptions(2, 10000000),
          network, &node)
          .ok());
  std::atomic<int> calls{0};
  ASSERT_TRUE(node->PostEvent(ProposeEvent{
      "first",
      [&](Status status) {
        EXPECT_TRUE(status.ok()) << status.ToString();
        ++calls;
      }}).ok());
  std::this_thread::sleep_for(40ms);
  EXPECT_EQ(calls.load(), 0);

  ASSERT_TRUE(node->PostEvent(ProposeEvent{
      "second",
      [&](Status status) {
        EXPECT_TRUE(status.ok()) << status.ToString();
        ++calls;
      }}).ok());
  EXPECT_TRUE(WaitUntil([&] { return calls.load() == 2; }));
  EXPECT_TRUE(node->Stop().ok());
}

TEST(RaftGroupCommitTest, StopFailsPendingBatchExactlyOnce) {
  TempDir directory;
  auto network = std::make_shared<SimNetwork>(7);
  std::unique_ptr<RaftNode> node;
  ASSERT_TRUE(
      CreateLeader(
          directory.path(), NodeOptions(64, 10000000),
          network, &node)
          .ok());
  std::atomic<int> calls{0};
  std::atomic<bool> ok{true};
  ASSERT_TRUE(node->PostEvent(ProposeEvent{
      "pending",
      [&](Status status) {
        ok.store(status.ok());
        ++calls;
      }}).ok());
  std::this_thread::sleep_for(20ms);
  EXPECT_EQ(calls.load(), 0);
  EXPECT_TRUE(node->Stop().ok());
  EXPECT_EQ(calls.load(), 1);
  EXPECT_FALSE(ok.load());
}

TEST(RaftGroupCommitTest, CallbackRunsAfterBatchDurability) {
  TempDir directory;
  auto network = std::make_shared<SimNetwork>(7);
  std::unique_ptr<RaftNode> node;
  ASSERT_TRUE(
      CreateLeader(
          directory.path(), NodeOptions(2, 10000000),
          network, &node)
          .ok());
  std::atomic<int> calls{0};
  ASSERT_TRUE(node->PostEvent(ProposeEvent{
      "durable-a",
      [&](Status status) {
        EXPECT_TRUE(status.ok()) << status.ToString();
        ++calls;
      }}).ok());
  ASSERT_TRUE(node->PostEvent(ProposeEvent{
      "durable-b",
      [&](Status status) {
        EXPECT_TRUE(status.ok()) << status.ToString();
        ++calls;
      }}).ok());
  ASSERT_TRUE(WaitUntil([&] { return calls.load() == 2; }));
  const uint64_t last_index = node->GetStatus().last_log_index;
  ASSERT_TRUE(node->Stop().ok());
  node.reset();

  std::unique_ptr<RaftLog> log;
  ASSERT_TRUE(RaftLog::Open(directory.path(), &log).ok());
  proto::LogEntry entry;
  ASSERT_TRUE(log->EntryAt(last_index, &entry).ok());
  EXPECT_EQ(entry.payload(), "durable-b");
  ASSERT_TRUE(log->EntryAt(last_index - 1, &entry).ok());
  EXPECT_EQ(entry.payload(), "durable-a");
}

TEST(RaftGroupCommitOptionsTest, RejectsInvalidBatchSettings) {
  TempDir directory;
  auto network = std::make_shared<SimNetwork>(7);
  std::unique_ptr<RaftNode> node;
  EXPECT_EQ(
      CreateLeader(
          directory.path(), NodeOptions(0, 100),
          network, &node)
          .code(),
      Code::kInvalidArgument);
  EXPECT_EQ(
      CreateLeader(
          directory.path(), NodeOptions(65, 100),
          network, &node)
          .code(),
      Code::kInvalidArgument);
  EXPECT_EQ(
      CreateLeader(
          directory.path(), NodeOptions(2, 0),
          network, &node)
          .code(),
      Code::kInvalidArgument);
}

}  // namespace
}  // namespace raftkv
