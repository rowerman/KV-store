#ifndef RAFTKV_TESTS_BENCH_BENCHMARK_RUNNER_H_
#define RAFTKV_TESTS_BENCH_BENCHMARK_RUNNER_H_

#include "bench/benchmark_support.h"

namespace raftkv {
namespace benchmark {

Status RunBenchmark(
    const Options& options, BenchmarkResult* result);

}  // namespace benchmark
}  // namespace raftkv

#endif  // RAFTKV_TESTS_BENCH_BENCHMARK_RUNNER_H_
