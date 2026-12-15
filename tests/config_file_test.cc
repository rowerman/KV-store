#include "raftkv/common/config_file.h"

#include <gtest/gtest.h>

#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <stdexcept>
#include <string>

namespace raftkv {
namespace {

class TempConfig {
 public:
  explicit TempConfig(const std::string& contents) {
    char pattern[] = "/tmp/raftkv-config-file-XXXXXX";
    const char* created = ::mkdtemp(pattern);
    if (created == nullptr) {
      throw std::runtime_error("mkdtemp failed");
    }
    directory_ = created;
    path_ = directory_ + "/test.conf";
    std::ofstream output(path_);
    output << contents;
  }

  ~TempConfig() {
    std::error_code error;
    std::filesystem::remove_all(directory_, error);
  }

  const std::string& path() const { return path_; }

 private:
  std::string directory_;
  std::string path_;
};

TEST(ConfigFileTest, ParsesTrimmedKeysValuesAndComments) {
  TempConfig file("# comment\n\n key = value \nother=a=b\n");
  ConfigValues values;
  ASSERT_TRUE(ReadConfigFile(file.path(), &values).ok());
  EXPECT_EQ(values.at("key"), "value");
  EXPECT_EQ(values.at("other"), "a=b");
}

TEST(ConfigFileTest, RejectsDuplicateMalformedAndMissingFile) {
  ConfigValues values;
  TempConfig duplicate("key=1\nkey=2\n");
  EXPECT_EQ(ReadConfigFile(duplicate.path(), &values).code(),
            Code::kInvalidArgument);

  TempConfig malformed("key\n");
  EXPECT_EQ(ReadConfigFile(malformed.path(), &values).code(),
            Code::kInvalidArgument);

  EXPECT_EQ(ReadConfigFile("/tmp/raftkv-config-does-not-exist", &values).code(),
            Code::kIOError);
}

}  // namespace
}  // namespace raftkv
