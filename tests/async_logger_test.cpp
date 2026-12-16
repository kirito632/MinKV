#include <cassert>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "base/async_logger.h"
#include "core/sharded_cache.h"
#include "test_temp_dir.h"

using namespace minkv::base;

namespace {

std::string read_file_all(const std::string &path) {
  std::ifstream in(path, std::ios::binary);
  assert(in.is_open() && "expected log file to exist");
  return std::string((std::istreambuf_iterator<char>(in)),
                     std::istreambuf_iterator<char>());
}

size_t count_occurrences(const std::string &haystack, const std::string &needle) {
  size_t count = 0;
  size_t pos = 0;
  while ((pos = haystack.find(needle, pos)) != std::string::npos) {
    ++count;
    pos += needle.size();
  }
  return count;
}

void test_disabled_memory_and_unified_error_sink() {
  std::cout << "=== 1. 未启用异步日志内存占用与统一错误输出测试 ===" << std::endl;

  assert(!AsyncLogger::isFileLoggingEnabled());
  assert(AsyncLogger::globalAllocatedBufferBytes() == 0);

  // 未启用文件日志时构造 ShardedCache（内部会启动 ExpirationManager 并发出 LOG_INFO），
  // 不应分配 4MB 异步缓冲区或启动全局日志线程。
  {
    minkv::db::ShardedCache<std::string, std::string> cache(64, 4);
    cache.put("k1", "v1");
    assert(cache.get("k1").value() == "v1");
  }
  assert(!AsyncLogger::isFileLoggingEnabled());
  assert(AsyncLogger::globalAllocatedBufferBytes() == 0);

  // 验证统一核心错误通道：注册自定义 sink 捕获 LOG_ERROR / LOG_WARN，
  // 确认不会触发异步文件日志缓冲区分配。
  std::mutex sink_mu;
  std::vector<std::pair<LogLevel, std::string>> captured;
  AsyncLogger::setCustomSink([&](LogLevel lvl, const std::string &line) {
    std::lock_guard<std::mutex> lock(sink_mu);
    captured.emplace_back(lvl, line);
  });

  LOG_WARN << "unified-warn-probe";
  LOG_ERROR << "unified-error-probe";

  // 触发真实持久化错误路径（读取不存在的 WAL 文件），确认核心错误经由统一通道输出。
  {
    minkv_test::ScopedTempDir tmp("async_logger_unified_err");
    minkv::db::WriteAheadLog wal(tmp.path(), 1000, false);
    auto scan = wal.scanFile(tmp.child("nonexistent_wal.log"));
    assert(scan.status == minkv::db::WriteAheadLog::ParseStatus::kIoError);
  }

  AsyncLogger::setCustomSink(nullptr);

  assert(!AsyncLogger::isFileLoggingEnabled());
  assert(AsyncLogger::globalAllocatedBufferBytes() == 0);

  bool saw_warn = false;
  bool saw_err = false;
  bool saw_wal_err = false;
  for (const auto &[lvl, line] : captured) {
    if (lvl == LogLevel::WARN && line.find("unified-warn-probe") != std::string::npos) {
      saw_warn = true;
    }
    if (lvl == LogLevel::ERROR && line.find("unified-error-probe") != std::string::npos) {
      saw_err = true;
    }
    if (lvl == LogLevel::ERROR && line.find("[WAL] cannot open") != std::string::npos) {
      saw_wal_err = true;
    }
  }
  assert(saw_warn);
  assert(saw_err);
  assert(saw_wal_err);

  std::cout << "  PASS: disabled buffer bytes=0, unified core error sink verified"
            << std::endl;
}

void test_direct_logger_lifecycle_and_shutdown_flush() {
  std::cout << "=== 2. 独立 AsyncLogger 延迟分配、flush 与退出刷盘测试 ===" << std::endl;

  minkv_test::ScopedTempDir tmp("async_logger_lifecycle");
  const std::string base = tmp.child("direct");
  const std::string log_path = base + ".log";

  AsyncLogger logger(base);
  // 构造后未 start 时占 0 字节
  assert(logger.allocatedBufferBytes() == 0);

  logger.start();
  logger.start(); // 重复 start 安全
  assert(logger.allocatedBufferBytes() >= 2 * sizeof(FixedBuffer));

  // 同步 flush() 语义：写入后立即 flush，无需 sleep 即可在文件中观测到
  const std::string first_line = "flush-probe-line\n";
  logger.append(first_line.data(), first_line.size());
  logger.flush();
  assert(read_file_all(log_path).find("flush-probe-line") != std::string::npos);

  // 紧接写入后立刻 stop()（不 sleep），验证退出前完整排空 currentBuffer_ 与 buffers_
  const int shutdown_lines = 250;
  for (int i = 0; i < shutdown_lines; ++i) {
    std::string line = "shutdown-drain-" + std::to_string(i) + "\n";
    logger.append(line.data(), line.size());
  }
  logger.stop();
  logger.stop(); // 重复 stop 安全

  // 停止后释放全部缓冲区
  assert(logger.allocatedBufferBytes() == 0);

  std::string content = read_file_all(log_path);
  assert(count_occurrences(content, "shutdown-drain-") ==
         static_cast<size_t>(shutdown_lines));
  assert(content.find("shutdown-drain-0\n") != std::string::npos);
  assert(content.find("shutdown-drain-249\n") != std::string::npos);

  // 再次 start -> append -> stop，确认重复启停不丢日志且释放缓冲
  logger.start();
  const std::string second_cycle = "second-cycle-line\n";
  logger.append(second_cycle.data(), second_cycle.size());
  logger.stop();
  assert(logger.allocatedBufferBytes() == 0);
  assert(read_file_all(log_path).find("second-cycle-line") != std::string::npos);

  std::cout << "  PASS: lazy alloc, flush(), immediate shutdown drain, repeat start/stop"
            << std::endl;
}

void test_global_file_logging_levels_and_concurrency() {
  std::cout << "=== 3. 全局异步文件日志级别与多线程并发刷盘测试 ===" << std::endl;

  minkv_test::ScopedTempDir tmp("async_logger_global");
  const std::string base = tmp.child("minkv_global");
  const std::string log_path = base + ".log";

  AsyncLogger::enableFileLogging(base);
  assert(AsyncLogger::isFileLoggingEnabled());
  assert(AsyncLogger::globalAllocatedBufferBytes() >= 2 * sizeof(FixedBuffer));

  // 日志级别过滤
  AsyncLogger::setLogLevel(LogLevel::DEBUG);
  LOG_DEBUG << "level-debug-visible";
  LOG_INFO << "level-info-visible";

  AsyncLogger::setLogLevel(LogLevel::ERROR);
  LOG_INFO << "level-info-filtered";
  LOG_WARN << "level-warn-filtered";
  LOG_ERROR << "level-error-visible";

  AsyncLogger::setLogLevel(LogLevel::INFO);
  LOG_INFO << "level-info-restored";

  // 并发写入
  const int thread_count = 4;
  const int logs_per_thread = 1000;
  std::vector<std::thread> threads;
  for (int i = 0; i < thread_count; ++i) {
    threads.emplace_back([i, logs_per_thread]() {
      for (int j = 0; j < logs_per_thread; ++j) {
        LOG_INFO << "CONC_LOG thread=" << i << " seq=" << j;
      }
    });
  }
  for (auto &t : threads) {
    t.join();
  }

  // 立即禁用文件日志（不 sleep）：必须排空所有 4000 条并发日志并释放全部缓冲区
  AsyncLogger::disableFileLogging();
  assert(!AsyncLogger::isFileLoggingEnabled());
  assert(AsyncLogger::globalAllocatedBufferBytes() == 0);

  const std::string content = read_file_all(log_path);
  assert(content.find("level-debug-visible") != std::string::npos);
  assert(content.find("level-info-visible") != std::string::npos);
  assert(content.find("level-info-filtered") == std::string::npos);
  assert(content.find("level-warn-filtered") == std::string::npos);
  assert(content.find("level-error-visible") != std::string::npos);
  assert(content.find("level-info-restored") != std::string::npos);
  assert(count_occurrences(content, "CONC_LOG ") ==
         static_cast<size_t>(thread_count * logs_per_thread));

  std::cout << "  PASS: levels, 4000 concurrent logs flushed on disable, buffer bytes=0"
            << std::endl;
}

} // namespace

int main() {
  test_disabled_memory_and_unified_error_sink();
  test_direct_logger_lifecycle_and_shutdown_flush();
  test_global_file_logging_levels_and_concurrency();
  std::cout << "All AsyncLogger & unified logging tests passed!" << std::endl;
  return 0;
}
