# bench

负责可复现的三节点 KV 压测、运行时 A/B 开关和原始结果记录。

- 上游调用方：`kv_bench` 命令行。
- 下游依赖：`client`、`server`、`raft`、`storage`。
- 修改注意：压测参数必须完整进入结果；正式 A/B 必须使用独立空目录和相同负载配置。

## 参数

- `--target=in-process|external`：进程内模式管理三节点；外部模式只创建客户端。
- `--workload=put|get|mixed|scan|get-missing` 与
  `--read-mode=local|raft-log|read-index` 分离。
- `--read-ratio` 只用于混合负载；`--key-distribution` 支持
  `uniform|zipf|sequential`，Zipf 固定 `theta=1.0`。
- `--preload-count` 在预热前串行写入并等待完成；`--repeat` 控制完整试验次数。
- `--bloom-filter`、`--group-commit` 和 Group Commit 批次参数直接覆盖运行配置。
- `--server-config` 读取完整运行配置档；外部模式必须提供。
- `--output=text|json` 和 `--result-file` 使用同一份结果模型。

## 执行模型

- `in-process` 为每个节点创建独立 EventLoop 和 KVServer，自动分配本地端口。
- 每个试验等待唯一 Leader 和副本追平，再执行预置、warmup 和固定时间窗口测量。
- 每个 worker 使用独立 EventLoop 和 KVClient；同一客户端的逻辑写串行执行。
- `get-missing` 的 NotFound 是预期成功，其他错误进入失败分类。
- 成功试验可清理 fresh 数据目录；失败试验保留目录和配置用于诊断。

## 测试

- `benchmark_support_test` 覆盖参数、Key 生成、统计和 text/JSON 输出。
- `benchmark_runner_test` 启动小型三节点进程内集群，验证预置、测量和结果汇总。
