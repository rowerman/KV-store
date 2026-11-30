#include <charconv>
#include <cstdint>
#include <fstream>
#include <functional>
#include <iostream>
#include <memory>
#include <sstream>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "raftkv/client/kv_client.h"
#include "raftkv/net/event_loop.h"
#include "raftkv/rpc/kv_methods.h"
#include "raftkv/rpc/rpc_client.h"
#include "rpc_kv.pb.h"

namespace raftkv {
namespace {

using CommandCallback = std::function<void(Status status)>;

struct CommandLineOptions {
  KVClientOptions client_options;
  std::string commands_file;
  bool has_commands_file = false;
  bool help = false;
};

void PrintUsage(const char* program) {
  std::cerr
      << "usage: " << program
      << " --endpoints=<host:port,...>"
      << " [--timeout-ms=<n>] [--max-retries=<n>]"
      << " [--commands=<file>]\n";
}

bool StartsWith(const std::string& value, const char* prefix) {
  return value.rfind(prefix, 0) == 0;
}

template <typename Integer>
Status ParseInteger(const std::string& value, Integer* output) {
  if (output == nullptr || value.empty()) {
    return Status::InvalidArgument("integer is empty");
  }
  Integer parsed = 0;
  const auto result = std::from_chars(
      value.data(), value.data() + value.size(), parsed);
  if (result.ec != std::errc() ||
      result.ptr != value.data() + value.size()) {
    return Status::InvalidArgument(
        "invalid integer: " + value);
  }
  *output = parsed;
  return Status::OK();
}

Status ParseEndpoint(
    const std::string& value, KVClientEndpoint* endpoint) {
  const size_t separator = value.find(':');
  if (separator == std::string::npos ||
      value.find(':', separator + 1) != std::string::npos) {
    return Status::InvalidArgument(
        "endpoint must be host:port");
  }
  endpoint->host = value.substr(0, separator);
  uint32_t port = 0;
  Status status =
      ParseInteger(value.substr(separator + 1), &port);
  if (!status.ok() || port == 0 || port > 65535) {
    return Status::InvalidArgument(
        "endpoint port is invalid");
  }
  endpoint->port = static_cast<uint16_t>(port);
  return Status::OK();
}

Status ParseEndpointList(
    const std::string& value,
    std::vector<KVClientEndpoint>* endpoints) {
  endpoints->clear();
  if (value.empty()) {
    return Status::InvalidArgument(
        "endpoint list is empty");
  }

  size_t begin = 0;
  while (begin <= value.size()) {
    const size_t end = value.find(',', begin);
    const std::string item = value.substr(
        begin, end == std::string::npos
                   ? std::string::npos
                   : end - begin);
    KVClientEndpoint endpoint;
    Status status = ParseEndpoint(item, &endpoint);
    if (!status.ok()) {
      return status;
    }
    endpoints->push_back(std::move(endpoint));
    if (end == std::string::npos) {
      break;
    }
    begin = end + 1;
    if (begin == value.size()) {
      return Status::InvalidArgument(
          "endpoint list has an empty entry");
    }
  }
  return Status::OK();
}

Status ParseCommandLine(
    int argc, char** argv, CommandLineOptions* options) {
  std::string endpoints;
  bool has_endpoints = false;
  for (int index = 1; index < argc; ++index) {
    const std::string argument(argv[index]);
    if (argument == "--help") {
      options->help = true;
      return Status::OK();
    }
    if (StartsWith(argument, "--endpoints=")) {
      endpoints = argument.substr(12);
      has_endpoints = true;
    } else if (StartsWith(argument, "--timeout-ms=")) {
      Status status = ParseInteger(
          argument.substr(13),
          &options->client_options.request_timeout_ms);
      if (!status.ok() ||
          options->client_options.request_timeout_ms == 0) {
        return Status::InvalidArgument(
            "invalid --timeout-ms");
      }
    } else if (StartsWith(argument, "--max-retries=")) {
      Status status = ParseInteger(
          argument.substr(14),
          &options->client_options.max_retries);
      if (!status.ok()) {
        return Status::InvalidArgument(
            "invalid --max-retries");
      }
    } else if (StartsWith(argument, "--commands=")) {
      options->commands_file = argument.substr(11);
      options->has_commands_file = true;
      if (options->commands_file.empty()) {
        return Status::InvalidArgument(
            "--commands path is empty");
      }
    } else {
      return Status::InvalidArgument(
          "unknown command line option: " + argument);
    }
  }

  if (!has_endpoints) {
    return Status::InvalidArgument(
        "--endpoints is required");
  }
  return ParseEndpointList(
      endpoints, &options->client_options.endpoints);
}

Status LoadCommands(
    const std::string& path, std::vector<std::string>* commands) {
  std::ifstream input(path);
  if (!input) {
    return Status::IOError(
        "cannot open command file: " + path);
  }

  commands->clear();
  std::string line;
  while (std::getline(input, line)) {
    const size_t begin = line.find_first_not_of(" \t");
    if (begin == std::string::npos || line[begin] == '#') {
      continue;
    }
    commands->push_back(line.substr(begin));
  }
  if (!input.eof()) {
    return Status::IOError(
        "failed while reading command file: " + path);
  }
  return Status::OK();
}

std::string TrimLeadingWhitespace(std::string value) {
  const size_t begin = value.find_first_not_of(" \t");
  return begin == std::string::npos ? std::string() : value.substr(begin);
}

bool IsQuitCommand(const std::string& line) {
  std::istringstream input(line);
  std::string command;
  input >> command;
  return command == "quit" || command == "exit";
}

void PrintStatus(const Status& status) {
  std::cout << status.ToString() << '\n';
}

void Complete(CommandCallback* callback, Status status) {
  if (callback != nullptr && *callback != nullptr) {
    CommandCallback current = std::move(*callback);
    *callback = nullptr;
    current(std::move(status));
  }
}

Status ExecutePut(
    KVClient* client, std::istringstream* input,
    CommandCallback done) {
  std::string key;
  if (!(*input >> key)) {
    std::cout << "usage: put <key> <value>\n";
    return Status::InvalidArgument("put key is missing");
  }
  std::string value;
  std::getline(*input, value);
  value = TrimLeadingWhitespace(std::move(value));
  Status status = client->Put(
      std::move(key), std::move(value),
      [done = std::move(done)](Status result) mutable {
        std::cout << (result.ok() ? "OK" : result.ToString())
                  << '\n';
        Complete(&done, result);
      });
  if (!status.ok()) {
    PrintStatus(status);
  }
  return status;
}

Status ExecuteGet(
    KVClient* client, std::istringstream* input,
    CommandCallback done) {
  std::string key;
  if (!(*input >> key)) {
    std::cout << "usage: get <key>\n";
    return Status::InvalidArgument("get key is missing");
  }
  Status status = client->Get(
      std::move(key), true,
      [done = std::move(done)](
          Status result, std::string value) mutable {
        if (result.ok()) {
          std::cout << value << '\n';
        } else {
          PrintStatus(result);
        }
        Complete(&done, result);
      });
  if (!status.ok()) {
    PrintStatus(status);
  }
  return status;
}

Status ExecuteDelete(
    KVClient* client, std::istringstream* input,
    CommandCallback done) {
  std::string key;
  if (!(*input >> key)) {
    std::cout << "usage: del <key>\n";
    return Status::InvalidArgument("delete key is missing");
  }
  Status status = client->Delete(
      std::move(key),
      [done = std::move(done)](Status result) mutable {
        std::cout << (result.ok() ? "OK" : result.ToString())
                  << '\n';
        Complete(&done, result);
      });
  if (!status.ok()) {
    PrintStatus(status);
  }
  return status;
}

Status ExecuteScan(
    KVClient* client, std::istringstream* input, bool local,
    CommandCallback done) {
  std::string start;
  std::string end;
  std::string limit_text;
  if (!(*input >> start >> end >> limit_text)) {
    std::cout << "usage: "
              << (local ? "scan-local" : "scan")
              << " <start> <end|-> <limit>\n";
    return Status::InvalidArgument("scan arguments are missing");
  }
  uint32_t limit = 0;
  Status status = ParseInteger(limit_text, &limit);
  if (!status.ok() || limit == 0 ||
      limit > kKvClientMaxScanLimit) {
    std::cout << "scan limit must be in [1, "
              << kKvClientMaxScanLimit << "]\n";
    return Status::InvalidArgument("scan limit is invalid");
  }
  if (end == "-") {
    end.clear();
  }

  auto on_scan =
      [done = std::move(done)](
          Status result, KVClientScanResult scan_result) mutable {
        if (result.ok()) {
          for (const auto& entry : scan_result.entries) {
            std::cout << entry.first << '\t' << entry.second << '\n';
          }
          std::cout << "has_more="
                    << (scan_result.has_more ? "true" : "false")
                    << '\n';
        } else {
          PrintStatus(result);
        }
        Complete(&done, result);
      };
  if (local) {
    status = client->ScanLocal(
        std::move(start), std::move(end), limit, std::move(on_scan));
  } else {
    status = client->Scan(
        std::move(start), std::move(end), limit, std::move(on_scan));
  }
  if (!status.ok()) {
    PrintStatus(status);
  }
  return status;
}

const char* RoleName(proto::KvNodeRole role) {
  switch (role) {
    case proto::KV_NODE_ROLE_FOLLOWER:
      return "follower";
    case proto::KV_NODE_ROLE_PRE_CANDIDATE:
      return "pre-candidate";
    case proto::KV_NODE_ROLE_CANDIDATE:
      return "candidate";
    case proto::KV_NODE_ROLE_LEADER:
      return "leader";
    default:
      return "unknown";
  }
}

Status ExecuteStatus(
    EventLoop* loop, RpcClient* status_client,
    CommandCallback done) {
  struct State {
    int connection_attempts = 0;
    int request_attempts = 0;
    std::function<void()> retry;
  };
  auto state = std::make_shared<State>();
  auto callback = std::make_shared<CommandCallback>(std::move(done));

  state->retry = [loop, status_client, state, callback] {
    if (!status_client->Connected()) {
      if (++state->connection_attempts > 80) {
        CommandCallback current = std::move(*callback);
        *callback = nullptr;
        if (current != nullptr) {
          current(Status::Timeout(
              "status endpoint is not connected"));
        }
        state->retry = nullptr;
        return;
      }
      loop->RunAfter(25, state->retry);
      return;
    }

    ++state->request_attempts;
    proto::KvStatusRequest request;
    status_client->Call(
        kKvStatusRpcMethod, request,
        [loop, state, callback](Status status, const RpcFrame& frame) {
          if (!status.ok()) {
            if (state->request_attempts < 3) {
              loop->RunAfter(25, state->retry);
              return;
            }
            PrintStatus(status);
            CommandCallback current = std::move(*callback);
            *callback = nullptr;
            if (current != nullptr) {
              current(std::move(status));
            }
            state->retry = nullptr;
            return;
          }

          proto::KvStatusResponse response;
          if (frame.msg_type !=
                  static_cast<uint8_t>(
                      RpcMessageType::kResponse) ||
              frame.method_id != kKvStatusRpcMethod ||
              !response.ParseFromString(frame.payload) ||
              response.status() != proto::STATUS_CODE_OK) {
            Status error = Status::Corruption(
                "invalid status response");
            PrintStatus(error);
            CommandCallback current = std::move(*callback);
            *callback = nullptr;
            if (current != nullptr) {
              current(std::move(error));
            }
            state->retry = nullptr;
            return;
          }

          std::cout << "node_id=" << response.node_id()
                    << " role=" << RoleName(response.role())
                    << " leader_id=" << response.leader_id()
                    << " term=" << response.current_term()
                    << " commit=" << response.commit_index()
                    << " applied=" << response.last_applied()
                    << " running="
                    << (response.running() ? "true" : "false")
                    << " voters=";
          for (int index = 0; index < response.voters_size();
               ++index) {
            if (index != 0) {
              std::cout << ',';
            }
            std::cout << response.voters(index);
          }
          std::cout << '\n';
          CommandCallback current = std::move(*callback);
          *callback = nullptr;
          if (current != nullptr) {
            current(Status::OK());
          }
          state->retry = nullptr;
        },
        500);
  };
  state->retry();
  return Status::OK();
}

Status ExecuteCommand(
    EventLoop* loop, KVClient* client, RpcClient* status_client,
    const std::string& line, CommandCallback done) {
  std::istringstream input(line);
  std::string command;
  input >> command;
  if (command.empty()) {
    Complete(&done, Status::OK());
    return Status::OK();
  }
  if (command == "help") {
    std::cout
        << "commands:\n"
        << "  put <key> <value>\n"
        << "  get <key>\n"
        << "  del <key>\n"
        << "  scan <start> <end|-> <limit>\n"
        << "  scan-local <start> <end|-> <limit>\n"
        << "  status\n"
        << "  quit\n";
    Complete(&done, Status::OK());
    return Status::OK();
  }
  if (command == "put") {
    return ExecutePut(client, &input, std::move(done));
  }
  if (command == "get") {
    return ExecuteGet(client, &input, std::move(done));
  }
  if (command == "del" || command == "delete") {
    return ExecuteDelete(client, &input, std::move(done));
  }
  if (command == "scan") {
    return ExecuteScan(client, &input, false, std::move(done));
  }
  if (command == "scan-local") {
    return ExecuteScan(client, &input, true, std::move(done));
  }
  if (command == "status") {
    return ExecuteStatus(loop, status_client, std::move(done));
  }

  std::cout << "unknown command: " << command << '\n';
  Complete(
      &done, Status::InvalidArgument("unknown command: " + command));
  return Status::OK();
}

int RunBatch(
    EventLoop* loop, KVClient* client, RpcClient* status_client,
    const std::vector<std::string>& commands) {
  size_t index = 0;
  int exit_code = 0;
  bool finished = false;
  std::function<void()> run_next;

  const auto finish = [&](int code) {
    if (finished) {
      return;
    }
    finished = true;
    exit_code = code;
    client->Stop();
    status_client->Disconnect();
    loop->Quit();
  };

  run_next = [&] {
    if (finished) {
      return;
    }
    while (index < commands.size()) {
      const std::string& line = commands[index++];
      if (IsQuitCommand(line)) {
        finish(0);
        return;
      }
      Status accepted = ExecuteCommand(
          loop, client, status_client, line,
          [&](Status result) {
            if (!result.ok()) {
              finish(1);
              return;
            }
            loop->QueueInLoop(run_next);
          });
      if (!accepted.ok()) {
        finish(1);
      }
      return;
    }
    finish(0);
  };

  run_next();
  loop->Loop();
  return exit_code;
}

}  // namespace
}  // namespace raftkv

int main(int argc, char** argv) {
  using namespace raftkv;

  CommandLineOptions command_line;
  Status status = ParseCommandLine(argc, argv, &command_line);
  if (!status.ok()) {
    std::cerr << status.ToString() << '\n';
    PrintUsage(argv[0]);
    return 1;
  }
  if (command_line.help) {
    PrintUsage(argv[0]);
    return 0;
  }

  std::vector<std::string> batch_commands;
  if (command_line.has_commands_file) {
    status = LoadCommands(
        command_line.commands_file, &batch_commands);
    if (!status.ok()) {
      std::cerr << status.ToString() << '\n';
      return 1;
    }
  }

  const KVClientEndpoint status_endpoint =
      command_line.client_options.endpoints.front();
  EventLoop loop;
  std::unique_ptr<KVClient> client;
  status = KVClient::Create(
      &loop, std::move(command_line.client_options), &client);
  if (!status.ok()) {
    std::cerr << status.ToString() << '\n';
    return 1;
  }
  status = client->Start();
  if (!status.ok()) {
    std::cerr << status.ToString() << '\n';
    return 1;
  }

  auto status_client = std::make_unique<RpcClient>(
      &loop, "kv-cli-status", status_endpoint.host,
      status_endpoint.port);
  status_client->Connect();

  if (command_line.has_commands_file) {
    return RunBatch(
        &loop, client.get(), status_client.get(), batch_commands);
  }

  std::thread input_thread([&loop, &client, &status_client] {
    std::string line;
    while (true) {
      std::cout << "raftkv> " << std::flush;
      if (!std::getline(std::cin, line)) {
        break;
      }
      const bool quit = IsQuitCommand(line);
      loop.QueueInLoop(
          [&loop, &client, &status_client,
           line = std::move(line), quit]() mutable {
            if (quit) {
              client->Stop();
              status_client->Disconnect();
              loop.Quit();
              return;
            }
            ExecuteCommand(
                &loop, client.get(), status_client.get(), line,
                [](Status) {});
          });
      if (quit) {
        return;
      }
    }
    loop.QueueInLoop([&loop, &client, &status_client] {
      client->Stop();
      status_client->Disconnect();
      loop.Quit();
    });
  });

  loop.Loop();
  input_thread.join();
  client.reset();
  return 0;
}
