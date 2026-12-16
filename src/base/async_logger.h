#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstring> // for memcpy
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

namespace minkv {
namespace base {

/**
 * @brief 日志级别枚举
 *
 * 定义了五个标准的日志级别，数值越大优先级越高。
 */
enum class LogLevel {
  DEBUG = 0, ///< 调试信息，开发阶段使用
  INFO = 1,  ///< 一般信息，程序正常运行状态
  WARN = 2,  ///< 警告信息，可能存在问题但不影响运行
  ERROR = 3, ///< 错误信息，程序出现错误但可以继续运行
  FATAL = 4  ///< 致命错误，程序无法继续运行
};

/**
 * @brief 固定大小的日志缓冲区（4MB）
 *
 * 仅在异步文件日志启动后按需分配，未启用异步日志时不占用内存。
 * @note 线程不安全，需要外部同步机制保护
 */
class FixedBuffer {
public:
  static constexpr size_t kBufferSize =
      4 * 1024 * 1024; ///< 4MB 缓冲区大小，平衡内存使用和 I/O 效率

  FixedBuffer() : data_(), cur_(data_) {}

  void append(const char *data, size_t len) {
    if (avail() >= len) {
      memcpy(cur_, data, len);
      cur_ += len;
    }
  }

  const char *data() const { return data_; }

  size_t length() const { return static_cast<size_t>(cur_ - data_); }

  size_t avail() const { return static_cast<size_t>(end() - cur_); }

  void reset() { cur_ = data_; }

  bool empty() const { return cur_ == data_; }

private:
  const char *end() const { return data_ + sizeof(data_); }

  char data_[kBufferSize];
  char *cur_;
};

/**
 * @brief 高性能异步日志器（支持按需启用文件日志与零缓冲 stderr 回退）
 *
 * 默认状态下不启动后台线程、不分配 4MB 缓冲区、不在当前目录创建 `minkv.log`；
 * 核心模块的 `LOG_WARN`/`LOG_ERROR`/`LOG_FATAL` 会经由统一格式同步输出到 `stderr`
 * （或自定义 sink）。调用 `enableFileLogging()` 后才按需分配双缓冲并启动后台写线程；
 * `stop()` / `disableFileLogging()` 保证将全部缓冲数据刷盘并释放缓冲区内存。
 */
class AsyncLogger {
public:
  using LogSink = std::function<void(LogLevel, const std::string &)>;

  /**
   * @brief 构造异步日志器（不预分配 4MB 缓冲区，直到 start() 或 append()）
   * @param basename 日志文件基础名称（实际文件为 `<basename>.log`）
   * @param rollSize 日志文件滚动大小，默认 500MB
   */
  explicit AsyncLogger(const std::string &basename, size_t rollSize = 500 * 1024 * 1024);

  /**
   * @brief 析构函数，确保排空所有未落盘日志并停止后台线程
   */
  ~AsyncLogger();

  AsyncLogger(const AsyncLogger &) = delete;
  AsyncLogger &operator=(const AsyncLogger &) = delete;

  /**
   * @brief 追加日志数据到缓冲区
   */
  void append(const char *logline, size_t len);

  /**
   * @brief 强制刷新缓冲区：若后台线程运行中，等待当前已入队数据写入文件
   */
  void flush();

  /**
   * @brief 启动异步日志线程并等待后台文件就绪（重复调用安全）
   */
  void start();

  /**
   * @brief 停止异步日志线程：排空所有待写缓冲区、执行最终 fsync、join 线程并释放缓冲
   */
  void stop();

  /**
   * @brief 强制将已写入数据 fsync 到磁盘（供 ERROR/FATAL 使用）
   */
  void sync();

  /**
   * @brief 查询本实例当前持有的 FixedBuffer 总字节数（未启动或已停止时为 0）
   */
  size_t allocatedBufferBytes() const;

  // ---- 全局统一日志控制接口 ----

  /**
   * @brief 启用全局异步文件日志（显式按需启动）
   * @param basename 日志文件基础路径（默认 "minkv" -> "minkv.log"）
   * @param rollSize 滚动阈值
   */
  static void enableFileLogging(const std::string &basename = "minkv",
                                size_t rollSize = 500 * 1024 * 1024);

  /**
   * @brief 禁用全局异步文件日志：刷盘、停止线程并释放全部 4MB 缓冲区
   */
  static void disableFileLogging();

  /**
   * @brief 查询全局异步文件日志是否已启用
   */
  static bool isFileLoggingEnabled() noexcept;

  /**
   * @brief 查询全局异步日志器当前占用的 FixedBuffer 总字节数（未启用时为 0）
   */
  static size_t globalAllocatedBufferBytes();

  /**
   * @brief 获取全局异步日志器单例（向后兼容：若尚未启用，则以默认 "minkv" 启动）
   */
  static AsyncLogger &instance();

  /**
   * @brief 设置全局日志级别（文件日志与自定义 sink 生效，也作为 stderr 下界）
   */
  static void setLogLevel(LogLevel level);
  static LogLevel getLogLevel();

  /**
   * @brief 设置未启用文件日志时 stderr 输出的最低级别（默认 WARN）
   */
  static void setStderrLogLevel(LogLevel level);
  static LogLevel getStderrLogLevel();

  /**
   * @brief 安装或清除自定义日志接收器（传空清除）
   */
  static void setCustomSink(LogSink sink);

  /**
   * @brief 快速判断当前配置下某级别日志是否需要格式化输出
   */
  static bool shouldLog(LogLevel level) noexcept;

  /**
   * @brief 内部使用：由 LogStream 析构提交一条已格式化的日志行
   */
  static void submitFormattedLog(LogLevel level, const std::string &line) noexcept;

private:
  void threadFunc();

  using Buffer = FixedBuffer;
  using BufferPtr = std::unique_ptr<Buffer>;
  using BufferVector = std::vector<BufferPtr>;

  const std::string basename_;
  const size_t rollSize_;

  std::atomic<bool> running_;
  std::atomic<bool> syncRequested_ {false};
  std::atomic<size_t> backendBufferBytes_ {0};
  std::thread thread_;
  std::mutex lifecycleMutex_;

  mutable std::mutex mutex_;
  std::condition_variable cond_;
  std::condition_variable readyCond_;
  std::condition_variable flushDoneCond_;

  bool workerReady_ {false};
  bool workerActive_ {false};
  uint64_t flushRequestSeq_ {0};
  uint64_t flushCompletedSeq_ {0};

  BufferPtr currentBuffer_;
  BufferPtr nextBuffer_;
  BufferVector buffers_;

  static std::atomic<LogLevel> logLevel_;
  static std::atomic<LogLevel> stderrLogLevel_;
  static std::atomic<bool> fileLoggingEnabled_;
  static std::atomic<bool> customSinkEnabled_;
};

/**
 * @brief 日志流类，提供类似 cout 的流式接口
 *
 * 对象生命周期结束时自动将日志内容提交到统一日志通道
 * （启用文件日志时写入 AsyncLogger，否则按级别原子写入 stderr 或自定义 sink）。
 */
class LogStream {
public:
  LogStream(LogLevel level, const char *file, int line);
  ~LogStream() noexcept;

  LogStream &operator<<(const char *str);
  LogStream &operator<<(const std::string &str);
  LogStream &operator<<(int val);
  LogStream &operator<<(long val);
  LogStream &operator<<(long long val);
  LogStream &operator<<(unsigned int val);
  LogStream &operator<<(unsigned long val);
  LogStream &operator<<(unsigned long long val);
  LogStream &operator<<(float val);
  LogStream &operator<<(double val);
  LogStream &operator<<(bool val);
  LogStream &operator<<(char c);

private:
  void formatHeader(LogLevel level, const char *file, int line);

  LogLevel level_;
  std::string buffer_;
};

#define LOG_DEBUG                                                        \
  if (minkv::base::AsyncLogger::shouldLog(minkv::base::LogLevel::DEBUG)) \
  minkv::base::LogStream(minkv::base::LogLevel::DEBUG, __FILE__, __LINE__)

#define LOG_INFO                                                        \
  if (minkv::base::AsyncLogger::shouldLog(minkv::base::LogLevel::INFO)) \
  minkv::base::LogStream(minkv::base::LogLevel::INFO, __FILE__, __LINE__)

#define LOG_WARN                                                        \
  if (minkv::base::AsyncLogger::shouldLog(minkv::base::LogLevel::WARN)) \
  minkv::base::LogStream(minkv::base::LogLevel::WARN, __FILE__, __LINE__)

#define LOG_ERROR                                                        \
  if (minkv::base::AsyncLogger::shouldLog(minkv::base::LogLevel::ERROR)) \
  minkv::base::LogStream(minkv::base::LogLevel::ERROR, __FILE__, __LINE__)

#define LOG_FATAL minkv::base::LogStream(minkv::base::LogLevel::FATAL, __FILE__, __LINE__)

} // namespace base
} // namespace minkv
