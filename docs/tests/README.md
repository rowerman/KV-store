# tests

- 当前全部 C++ 测试源统一放在此目录。
- 单元测试验证单个模块及其直接影响范围。
- 后续故障注入和性能测试也直接在此目录增加独立源文件。
- 修改注意：故障注入必须可复现；测试不得依赖真实公网或固定执行顺序。

## Sanitizer 全量扫描

项目使用 `asan` 和 `tsan` CMake Preset。全量验收时先重新 configure 和构建，
再执行完整 CTest：

```bash
cmake --preset asan
cmake --build --preset asan
ASAN_OPTIONS=detect_leaks=1:halt_on_error=1:abort_on_error=1 \
UBSAN_OPTIONS=halt_on_error=1:print_stacktrace=1 \
ctest --preset asan --output-on-failure

cmake --preset tsan
cmake --build --preset tsan
TSAN_OPTIONS=halt_on_error=1:second_deadlock_stack=1 \
ctest --preset tsan --output-on-failure
```

- 当前完整测试集为 259 项，新增运行配置、读模式、Bloom、Group Commit 和压测运行器
  覆盖。
- TSan 继续使用 `setarch x86_64 -R` 启动器处理当前内核的地址映射兼容问题。
- 不允许通过跳过测试、关闭 Sanitizer 或无关抑制项隐藏报告。
- 并发套件应重复运行；超时或短命 Leader 失败应先检查测试配置是否覆盖了
  Sanitizer 下的调度开销。

## F6.3.7 受影响范围回归

Raft 配置增量维护修复后的执行结果：

- Debug：`Raft`、`Snapshot` 相关 60/60 通过。
- Release：`Benchmark`、`Raft`、`Snapshot` 相关 69/69 通过。
- ASan/UBSan：RaftNode、Replication、Group Commit、ConfChange 和
  BenchmarkRunner 25/25 通过。
- TSan：同一范围 25/25 通过；配置隔离用例额外连续 20 轮通过，
  BenchmarkRunner 连续 3 轮通过。
- ASan 下移除 Leader 用例连续 10 轮、Release 下配置索引用例连续 10 轮通过。
- Release 基准参数、统计和运行器 9/9 通过。
- Sanitizer 偶发失败已通过消除测试前未完成的模拟网络事件、等待 Leader 与任期
  稳定后再提案、放宽基准启动等待到 30 秒修复，不是通过关闭 Sanitizer 或跳过
  断言处理。

