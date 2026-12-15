# RaftKV

RaftKV 是一个使用 C++17 实现的分布式键值存储。项目包含基于 Raft 的强一致写入、
ReadIndex 和 Raft 日志读路径、LSM-Tree 持久化、异步 epoll 网络层、Protobuf RPC、
客户端 SDK、命令行工具、故障演练脚本和三节点压测工具。

当前实现覆盖设计和功能记录中的 Phase 0-6，支持：

- 多节点自动选主、日志复制、快照和成员变更。
- Put、Delete、Get、Scan 和只读状态查询。
- 客户端自动跟随 Leader、超时换节点和幂等重试。
- MemTable、WAL、SSTable、Bloom Filter、Compaction 和快照恢复。
- CLI 交互/批处理、Leader 强杀故障演练、进程内/外部模式压测。

## 环境与构建

项目使用 Linux `epoll`，需要支持 C++17 的编译器；CMake Preset 需要 CMake 3.23
或更高版本。GTest、Protobuf、Threads 和 vcpkg 在共享开发环境中已经安装。

```bash
source /home/devtools/env.sh
```

Debug 构建和测试：

```bash
cmake --preset dev
cmake --build --preset dev
ctest --preset dev
```

只构建常用程序：

```bash
cmake --build --preset dev --target raftkv_server raftkv_cli kv_bench
```

其他构建配置：

```bash
cmake --preset release
cmake --build --preset release

cmake --preset asan
cmake --build --preset asan

cmake --preset tsan
cmake --build --preset tsan
```

构建依赖由根目录 `vcpkg.json` 声明，并从共享 vcpkg 根读取。普通 CMake 配置不会
自动修改共享依赖树；依赖增删由管理员显式执行 vcpkg 安装。

## 启动三节点集群

先创建三个独立的数据目录：

```bash
mkdir -p /tmp/raftkv/node{1,2,3}
```

在三个终端中分别启动一个节点。`--peers` 必须包含本节点；`--addr` 是本节点对外
RPC 地址，`--listen-ip` 是本地监听地址。

终端 1：

```bash
./build/raftkv_server \
  --id=1 \
  --addr=127.0.0.1:8001 \
  --listen-ip=127.0.0.1 \
  --peers=1@127.0.0.1:8001,2@127.0.0.1:8002,3@127.0.0.1:8003 \
  --data-dir=/tmp/raftkv/node1 \
  --rpc-io-threads=2
```

终端 2：

```bash
./build/raftkv_server \
  --id=2 \
  --addr=127.0.0.1:8002 \
  --listen-ip=127.0.0.1 \
  --peers=1@127.0.0.1:8001,2@127.0.0.1:8002,3@127.0.0.1:8003 \
  --data-dir=/tmp/raftkv/node2 \
  --rpc-io-threads=2
```

终端 3：

```bash
./build/raftkv_server \
  --id=3 \
  --addr=127.0.0.1:8003 \
  --listen-ip=127.0.0.1 \
  --peers=1@127.0.0.1:8001,2@127.0.0.1:8002,3@127.0.0.1:8003 \
  --data-dir=/tmp/raftkv/node3 \
  --rpc-io-threads=2
```

服务端的主要参数如下：

| 参数 | 说明 |
| :--- | :--- |
| `--id` | 当前节点的非零 ID |
| `--addr` | 当前节点的数字 IPv4 地址和端口 |
| `--peers` | 已知节点地址列表，格式为 `id@host:port,...` |
| `--voters` | 初始 Voter ID 列表，格式为 `id,id,...`；省略时全部节点为 Voter |
| `--data-dir` | 当前节点独立的数据目录 |
| `--listen-ip` | 本地监听 IP，默认 `0.0.0.0` |
| `--rpc-io-threads` | 客户端 RPC IO 线程数，`0` 表示使用默认值 |
| `--config` | 完整服务端运行配置档 |

运行中按 `Ctrl+C` 或发送 `SIGTERM` 会触发优雅退出。重启节点时应继续使用原数据目录；
不要同时让两个节点进程使用同一个数据目录或监听端口。

`KvStatus` 会返回当前 Voter 列表。内部控制面可通过 `KvAdmin` RPC 请求加入 Voter、
移除 Voter 或让 Leader 下台；这些接口供 RaftPD 联调使用，不属于用户 KV 数据协议。

## 使用 CLI

连接任意一个可访问节点即可，客户端会根据 `NotLeader` 响应自动切换到 Leader：

```bash
./build/raftkv_cli \
  --endpoints=127.0.0.1:8001,127.0.0.1:8002,127.0.0.1:8003 \
  --timeout-ms=2000 \
  --max-retries=3
```

进入交互模式后可使用：

```text
put <key> <value>
get <key>
del <key>
scan <start> <end|-> <limit>
scan-local <start> <end|-> <limit>
status
help
quit
```

示例：

```text
raftkv> put hello world
OK
raftkv> get hello
world
raftkv> scan hello z 10
hello	world
has_more=false
raftkv> del hello
OK
raftkv> status
node_id=1 role=leader leader_id=1 term=2 commit=5 applied=5 running=true
```

Scan 使用半开区间 `[start, end)`，结束 Key 写 `-` 表示扫描到末尾，`limit` 的范围为
1-10000。普通 `get` 和 `scan` 走线性一致读路径；`scan-local` 只读取第一个
Endpoint 对应节点的本地 LSM，可能返回旧数据，仅用于诊断和副本比对。`status` 也只
查询第一个 Endpoint 对应节点。

批处理模式从文件逐行读取命令，空行和以 `#` 开头的行会被忽略：

```text
# /tmp/raftkv.commands
put demo-1 alpha
put demo-2 beta
get demo-1
scan demo-1 demo-3 10
del demo-1
```

```bash
./build/raftkv_cli \
  --endpoints=127.0.0.1:8001,127.0.0.1:8002,127.0.0.1:8003 \
  --commands=/tmp/raftkv.commands
```

批处理一次只执行一条命令并等待其完成；遇到失败会立即停止并返回非零退出码。

## 服务端运行配置

`--config=PATH` 加载 key=value 格式的完整运行配置。配置档必须包含所有 RPC、TCP、
Raft、RaftLog、LSM 和 Group Commit 参数；缺项、重复项或未知项都会被拒绝。节点 ID、
地址、Peer 列表和数据目录仍由命令行提供。运行参数按“默认值、配置文件、命令行”
的顺序覆盖，因此命令行显式给出的 `--rpc-io-threads` 优先于配置文件。

[`docs/bench/benchmark-profile.conf`](docs/bench/benchmark-profile.conf) 是一份可直接加载的
完整配置示例。正式基准必须让服务端和 `kv_bench` 使用同一份配置。各字段含义和服务端
生命周期约束见 [`docs/server/README.md`](docs/server/README.md)。

## 读写语义

- Put 和 Delete 先经过 Raft 提交并 Apply，成功回调后才表示数据已经写入状态机。
- CLI 的普通 Get 和 Scan 使用 ReadIndex，只有确认当前节点仍是 Leader 且本地
  Apply 已追上读索引后才返回。
- SDK 可显式选择本地读、Raft 日志读或 ReadIndex；本地读吞吐更高，但可能读到旧数据。
- 客户端重试写请求时保持相同的 `client_id + seq_num`，服务端按该组合幂等去重。
- 写请求最终超时时，结果可能已经提交。此时该 `KVClient` 不再接受后续写请求，
  调用方应创建新的客户端再发起新的逻辑写入。

## C++ 客户端接入

客户端库目标为 `raftkv_client`。核心流程如下，最终结果通过回调返回；操作函数的返回
`Status` 只表示请求是否成功进入客户端队列。

```cpp
#include <iostream>
#include <memory>
#include <utility>

#include "raftkv/client/kv_client.h"
#include "raftkv/net/event_loop.h"

int main() {
  raftkv::EventLoop loop;
  raftkv::KVClientOptions options;
  options.endpoints = {
      {"127.0.0.1", 8001},
      {"127.0.0.1", 8002},
      {"127.0.0.1", 8003},
  };

  std::unique_ptr<raftkv::KVClient> client;
  raftkv::Status status =
      raftkv::KVClient::Create(&loop, std::move(options), &client);
  if (!status.ok()) {
    return 1;
  }
  status = client->Start();
  if (!status.ok()) {
    return 1;
  }

  status = client->Put(
      "hello", "world", [&](raftkv::Status result) {
        // 业务结果只能在回调中判断。
        if (!result.ok()) {
          std::cerr << result.ToString() << '\n';
        }
        client->Stop();
        loop.Quit();
      });
  if (!status.ok()) {
    client->Stop();
    return 1;
  }

  loop.Loop();
  client.reset();
  return 0;
}
```

所有客户端回调都在创建 `EventLoop` 的线程执行。`EventLoop` 必须晚于 `KVClient`
销毁。完整接口见 [`include/raftkv/client/kv_client.h`](include/raftkv/client/kv_client.h)
和 [`docs/client/README.md`](docs/client/README.md)。

## 故障演练

构建服务端和 CLI 后，可以一键执行三节点 Leader 强杀演练：

```bash
./scripts/cluster_demo.sh
```

脚本会启动三节点、写入 1,000 条数据、强杀 Leader、等待重新选主、再写入 1,000 条、
重启原节点，并通过每个节点的 `scan-local` 校验副本一致。常用配置：

```bash
NODE_COUNT=5 WRITE_COUNT=500 PORT_BASE=19001 ./scripts/cluster_demo.sh
```

如果不指定 `RUN_DIR`，脚本会在构建目录下创建独立运行目录并保留日志、PID 和数据，
便于失败后排查。详细流程和环境变量见 [`docs/scripts/README.md`](docs/scripts/README.md)。

## 性能压测

正式性能数据应使用 Release 构建：

```bash
cmake --preset release
cmake --build --preset release --target kv_bench
```

进程内三节点 Put 压测示例：

```bash
mkdir -p bench-results
./build-release/kv_bench \
  --target=in-process \
  --server-config=docs/bench/benchmark-profile.conf \
  --workload=put \
  --threads=4 \
  --duration-ms=5000 \
  --repeat=3 \
  --output=json \
  --result-file=bench-results/put.json
```

`--workload` 支持 `put`、`get`、`mixed`、`scan` 和 `get-missing`；
`--read-mode` 支持 `local`、`raft-log` 和 `read-index`。Bloom Filter、Group Commit
可通过 `--bloom-filter=on|off`、`--group-commit=on|off` 切换。

外部模式不会管理服务端进程，必须提供 `--endpoints`，并让服务端和压测器加载同一份
完整配置档：

```bash
./build-release/kv_bench \
  --target=external \
  --endpoints=127.0.0.1:8001,127.0.0.1:8002,127.0.0.1:8003 \
  --server-config=docs/bench/benchmark-profile.conf \
  --workload=mixed \
  --threads=4 \
  --duration-ms=5000
```

参数、结果格式、正式基准口径和历史数据见 [`docs/bench/README.md`](docs/bench/README.md)。

## 测试

Debug 全量测试：

```bash
cmake --build --preset dev
ctest --preset dev --output-on-failure
```

修改某一模块后，可以先运行相关测试。例如：

```bash
ctest --preset dev -R 'KVClient|KVServer' --output-on-failure
```

ASan/UBSan：

```bash
cmake --preset asan
cmake --build --preset asan
ASAN_OPTIONS=detect_leaks=1:halt_on_error=1:abort_on_error=1 \
UBSAN_OPTIONS=halt_on_error=1:print_stacktrace=1 \
ctest --preset asan --output-on-failure
```

TSan：

```bash
cmake --preset tsan
cmake --build --preset tsan
TSAN_OPTIONS=halt_on_error=1:second_deadlock_stack=1 \
ctest --preset tsan --output-on-failure
```

## 使用限制

- 当前 Endpoint 和 Peer 只接受数字 IPv4 地址及非零端口，不接受域名。
- 当前 RPC 没有认证和传输加密，只应在可信网络中运行。
- `local` 读和 `scan-local` 可能返回旧数据，不能用于需要线性一致性的业务路径。
- 不要删除仍在运行节点的数据目录，也不要在多个节点间复用同一数据目录。

## 项目文档

- 模块职责和依赖：[`docs/README.md`](docs/README.md)
- 总体设计：[`Raftkv Technical Design.md`](<Raftkv Technical Design.md>)
- Phase 和 Feature 进度：[`Feature Record.md`](<Feature Record.md>)
- 服务端：[`docs/server/README.md`](docs/server/README.md)
- 客户端：[`docs/client/README.md`](docs/client/README.md)
- 存储引擎：[`docs/storage/README.md`](docs/storage/README.md)
- Raft：[`docs/raft/README.md`](docs/raft/README.md)
- 测试：[`docs/tests/README.md`](docs/tests/README.md)

