#ifndef RAFTKV_SERVER_SERVER_CONFIG_H_
#define RAFTKV_SERVER_SERVER_CONFIG_H_

#include <string>

#include "raftkv/common/status.h"
#include "raftkv/server/kv_server.h"

namespace raftkv {

// 从完整 key=value 配置档覆盖运行参数，拓扑字段保持调用方值。
Status LoadServerRuntimeConfig(
    const std::string& path, KVServerOptions* options);

std::string FormatServerRuntimeConfig(
    const KVServerOptions& options);

std::string FormatServerRuntimeConfigJson(
    const KVServerOptions& options);

}  // namespace raftkv

#endif  // RAFTKV_SERVER_SERVER_CONFIG_H_
