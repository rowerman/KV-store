#include <iostream>
#include <string>

#include "bench/benchmark_runner.h"
#include "bench/benchmark_support.h"

int main(int argc, char** argv) {
  raftkv::benchmark::Options options;
  bool help_requested = false;
  raftkv::Status status = raftkv::benchmark::ParseOptions(
      argc, argv, &options, &help_requested);
  if (!status.ok()) {
    std::cerr << status.ToString() << '\n'
              << raftkv::benchmark::HelpText();
    return 1;
  }
  if (help_requested) {
    std::cout << raftkv::benchmark::HelpText();
    return 0;
  }

  raftkv::benchmark::BenchmarkResult result;
  status = raftkv::benchmark::RunBenchmark(options, &result);
  if (!status.ok()) {
    std::cerr << status.ToString() << '\n';
    return 1;
  }
  const std::string output =
      options.output == raftkv::benchmark::OutputFormat::kJson
          ? raftkv::benchmark::FormatResultJson(options, result)
          : raftkv::benchmark::FormatResultText(options, result);
  std::cout << output << '\n';
  if (!options.result_file.empty()) {
    status = raftkv::benchmark::WriteResultFile(
        options.result_file, output + "\n");
    if (!status.ok()) {
      std::cerr << status.ToString() << '\n';
      return 1;
    }
  }
  return result.success ? 0 : 1;
}
