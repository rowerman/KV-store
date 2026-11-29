# scripts

存放本地集群启停、数据清理、`kill -9` 故障演练和性能测试编排脚本。

- 上游调用方：开发者和 CI。
- 下游依赖：构建产物、服务端和客户端可执行文件。
- 修改注意：脚本必须显式限定操作目录和进程范围，避免误删数据或终止无关进程。

## cluster_demo.sh

默认执行 3 节点故障演练：

```bash
./scripts/cluster_demo.sh
```

5 节点演练：

```bash
NODE_COUNT=5 ./scripts/cluster_demo.sh
```

常用环境变量：

```text
NODE_COUNT              3 或 5，默认 3
PORT_BASE               起始端口，默认 18001
WRITE_COUNT             每批写入数，默认 1000
BUILD_DIR               构建目录，默认 <repo>/build
RUN_DIR                 必须为空；默认在 BUILD_DIR 下创建唯一目录
SERVER_BIN              默认 <BUILD_DIR>/raftkv_server
CLI_BIN                 默认 <BUILD_DIR>/raftkv_cli
WAIT_TIMEOUT_SECONDS    启动/选主等待时间，默认 30
SCAN_TIMEOUT_SECONDS    副本追平等待时间，默认 30
```

执行流程：

1. 检查 3/5 节点配置、二进制、端口和运行目录。
2. 启动全部节点并记录 PID、日志和数据目录。
3. 通过每个节点的只读 `status` RPC 等待所有节点运行且存在唯一 Leader。
4. 使用 `raftkv_cli --commands=<file>` 串行写入第一批 1,000 条数据。
5. 根据状态 RPC 定位 Leader，执行 `kill -9`，等待 1 秒后等待新 Leader。
6. 串行写入第二批 1,000 条数据。
7. 使用原数据目录重启被强杀节点。
8. 逐个节点执行 `scan-local`，轮询到所有 Key/Value 完全一致。

工作负载失败时会按已成功行数从断点续写，避免短暂换主导致整批重放。脚本不会按
进程名全局 kill，只在 `/proc/<pid>/cmdline` 确认数据目录匹配后终止本次进程。
运行目录和日志默认保留，便于失败诊断。

