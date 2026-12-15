#ifndef RAFTKV_COMMON_CONFIG_FILE_H_
#define RAFTKV_COMMON_CONFIG_FILE_H_

#include <string>
#include <unordered_map>

#include "raftkv/common/status.h"

namespace raftkv {

using ConfigValues = std::unordered_map<std::string, std::string>;

// 读取严格 key=value 配置；空行和整行注释会被忽略。
Status ReadConfigFile(const std::string& path, ConfigValues* values);

}  // namespace raftkv

#endif  // RAFTKV_COMMON_CONFIG_FILE_H_
