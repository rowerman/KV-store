#include "raftkv/common/config_file.h"

#include <fstream>
#include <string>
#include <string_view>
#include <utility>

namespace raftkv {
namespace {

std::string_view Trim(std::string_view value) {
  const std::size_t begin = value.find_first_not_of(" \t\r");
  if (begin == std::string_view::npos) {
    return {};
  }
  const std::size_t end = value.find_last_not_of(" \t\r");
  return value.substr(begin, end - begin + 1);
}

}  // namespace

Status ReadConfigFile(
    const std::string& path, ConfigValues* values) {
  if (path.empty() || values == nullptr) {
    return Status::InvalidArgument(
        "config path or output is empty");
  }
  std::ifstream input(path);
  if (!input) {
    return Status::IOError("cannot open config: " + path);
  }

  ConfigValues parsed;
  std::string line;
  std::size_t line_number = 0;
  while (std::getline(input, line)) {
    ++line_number;
    const std::string_view trimmed = Trim(line);
    if (trimmed.empty() || trimmed.front() == '#') {
      continue;
    }
    const std::size_t separator = trimmed.find('=');
    if (separator == std::string_view::npos) {
      return Status::InvalidArgument(
          "config line has no '=': " + std::to_string(line_number));
    }
    const std::string key(Trim(trimmed.substr(0, separator)));
    const std::string value(
        Trim(trimmed.substr(separator + 1)));
    if (key.empty() || value.empty()) {
      return Status::InvalidArgument(
          "config key or value is empty: " +
          std::to_string(line_number));
    }
    if (!parsed.emplace(key, value).second) {
      return Status::InvalidArgument(
          "config key is duplicated: " + key);
    }
  }
  if (!input.eof()) {
    return Status::IOError("failed while reading config: " + path);
  }
  *values = std::move(parsed);
  return Status::OK();
}

}  // namespace raftkv
