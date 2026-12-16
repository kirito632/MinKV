#pragma once

#include <cstdlib>
#include <filesystem>
#include <stdexcept>
#include <string>
#include <system_error>
#include <unistd.h>
#include <vector>

namespace minkv_test {

class ScopedTempDir {
 public:
  explicit ScopedTempDir(const std::string& prefix = "test") {
    std::error_code ec;
    auto base = std::filesystem::temp_directory_path(ec);
    if (ec || base.empty()) {
      base = "/tmp";
    }
    std::string tmpl = (base / ("minkv_" + prefix + "_XXXXXX")).string();
    std::vector<char> buf(tmpl.begin(), tmpl.end());
    buf.push_back('\0');
    char* created = ::mkdtemp(buf.data());
    if (created == nullptr) {
      throw std::runtime_error("mkdtemp failed for template: " + tmpl);
    }
    path_ = created;
  }

  ~ScopedTempDir() {
    if (!path_.empty()) {
      std::error_code ec;
      std::filesystem::remove_all(path_, ec);
    }
  }

  ScopedTempDir(const ScopedTempDir&) = delete;
  ScopedTempDir& operator=(const ScopedTempDir&) = delete;

  ScopedTempDir(ScopedTempDir&& other) noexcept : path_(std::move(other.path_)) {
    other.path_.clear();
  }

  ScopedTempDir& operator=(ScopedTempDir&& other) noexcept {
    if (this != &other) {
      if (!path_.empty()) {
        std::error_code ec;
        std::filesystem::remove_all(path_, ec);
      }
      path_ = std::move(other.path_);
      other.path_.clear();
    }
    return *this;
  }

  const std::string& path() const { return path_; }

  std::string child(const std::string& name) const {
    return (std::filesystem::path(path_) / name).string();
  }

 private:
  std::string path_;
};

}  // namespace minkv_test
