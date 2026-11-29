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

## F6.3.7 正式基准口径

正式数据使用 `benchmark-profile.conf`：Release、3 节点进程内、4 客户端、
5 秒测量窗口、每组 3 次、独立空数据目录、500 Key、16 字节 Key、100 字节 Value。
除明确列出的 A/B 开关外，运行配置完全一致。

默认 150–300 ms 选举窗口在 4 个并发写入下会被逐条 Raft fsync 拉长心跳间隔，
出现 Leader 抖动和 Timeout。正式 profile 将选举窗口固定为 800–1200 ms，使测试
测量目标功能而不是选举抖动。这个差异已经写入结果，不能把正式数据当作默认配置的
稳定性结论。

### 四组基础负载

| 负载 | 中位 QPS | QPS 范围 | P50 | P99 | P999 | 试验 |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| Put | 78.90 | 71.42–86.08 | 55.07 ms | 274.49 ms | 922.64 ms | 3/3 成功 |
| ReadIndex Get | 118.01 | 114.72–118.29 | 50.46 ms | 50.62 ms | 50.65 ms | 3/3 成功 |
| 70/30 混合 | 73.08 | 71.23–91.69 | 50.58 ms | 500.80 ms | 756.14 ms | 3/3 成功 |
| Scan(limit=100) | 117.59 | 117.55–117.59 | 50.65 ms | 50.88 ms | 51.01 ms | 3/3 成功 |

Get/Scan 的 50 ms 级 P50 主要来自 KVClient 遇到 Follower 时的固定重试退避，
不是存储读取耗时。写入 P99 明显较高，原因是 Raft 日志和 LSM WAL 持久化抖动。

### 三种读路径

| 读路径 | 中位 QPS | P50 | P99 | 语义 |
| :--- | ---: | ---: | ---: | :--- |
| 本地读 | 42,627.9 | 83.24 µs | 193.75 µs | 读取目标节点本地状态，可能读到旧数据，不是线性一致读 |
| Raft 日志读 | 76.50 | 54.93 ms | 1.05 s | Leader 写入当前 term No-Op 屏障，提交并 Apply 后读取 |
| ReadIndex | 118.01 | 50.46 ms | 50.62 ms | Leader 经多数派心跳确认读索引，并等待本地 Apply 追平 |

本地读吞吐高两个数量级以上，但语义最弱。Raft 日志读和 ReadIndex 都包含共识屏障；
两者不能统称为同一种线性一致实现。

### Bloom Filter A/B

使用 2,000 Key、100% 不存在 Key、本地读和 Group Commit 开启，固定相同种子与数据
规模。

| Bloom | 中位 QPS | P50 | P99 | 结果 |
| :--- | ---: | ---: | ---: | :--- |
| 开启 | 51,283.2 | 69.24 µs | 156.55 µs | 3/3 成功 |
| 关闭 | 52,044.8 | 68.45 µs | 154.61 µs | 3/3 成功 |

开启 Bloom 的中位 QPS 低 1.46%。当前数据规模在页缓存中命中率很高，额外哈希与
Filter Block 查询没有带来收益；不能据此推导大容量冷数据场景的结论。

### Group Commit A/B

4 客户端下，逐条 fsync 中位 78.90 QPS，Group Commit 中位 77.28 QPS，开启模式低
2.05%，P50 均约 55.1 ms。单客户端写串行且只有 4 个并发提案，批次规模不足。

16 客户端压力补充试验中，逐条 fsync 中位 265.01 QPS；Group Commit 3 次中 1 次出现
底层写 Timeout，随后该客户端按“写结果未知”规则快速失败后续请求。该结果不作为有效
A/B，只作为当前高并发下的稳定性边界记录。

## 性能修复

gprof 发现 Follower 每处理一批 AppendEntries 都会从快照位置重新扫描整段日志。
修复前 30 秒 mixed 采样中，`RaftLog::EntryAt` 约 98.5 万次、`Crc32` 约 107 万次，
配置重建占主要采样时间。

现在常规追加只扫描新增日志；只有发生日志截断或配置索引回退时才全量重建。Leader
普通追加也会同步推进配置索引。修复后同一采样中 `EntryAt` 降到 7,854 次，
`Crc32` 降到 55,969 次，gprof 总采样时间从 1.29 秒降到 0.29 秒。

最终 5 秒 mixed 试验中位 QPS 从 66.91 提升到 73.08，提升 9.22%；另有修复后短跑为
79.97 QPS，说明跨试验仍有明显抖动，正式结论采用三次中位数。

## perf 与系统调用

使用以下口径采集 30 秒 mixed 热点：

```bash
perf record -F 99 -g -p <kv_bench_pid> -o perf-mixed-full.data -- sleep 30
perf report -i perf-mixed-full.data --stdio --no-children --sort dso,symbol
```

- 采集 97 个样本，无丢失。用户态没有单一占主导的 CPU 函数；剩余时间主要在
  epoll/futex 等待、TCP 发送和 RaftLog/LSM fsync。
- 当前内核没有可用的 vmlinux，内核符号仍显示为地址，因此不给出内核函数级归因。
- `strace -f -c` 显示 futex 47.07%、epoll_wait 44.28%、fsync 2.99%；fsync 平均
  169 µs。`openat` 从修复前约 18.3 万次降到 4,524 次，与消除重复日志解码一致。

## 原始结果

- 最终 JSON：[final](/home/hanwen/C++/KV-store/docs/bench/results/20261129/final)
- 默认选举窗口失败样本：`docs/bench/results/20261129/base-put-default-election.json`
- 16 客户端压力样本：`group-commit-off-16-stress.json`、
  `group-commit-on-16-stress.json`
- gprof 修复前后：`docs/bench/results/20261129/gprof-mixed-flat.txt`、
  `gprof-mixed-after-fix-flat.txt`
- perf 数据与报告：`docs/bench/results/20261129/perf-mixed-full.data`、
  `perf-mixed-full-report.txt`

## 测试

- `benchmark_support_test` 覆盖参数、Key 生成、统计和 text/JSON 输出。
- `benchmark_runner_test` 启动小型三节点进程内集群，验证预置、测量和结果汇总。
