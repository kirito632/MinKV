#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <limits>
#include <optional>
#include <stdexcept>

namespace minkv {
namespace db {
namespace ttl {

using SteadyClock = std::chrono::steady_clock;
using WallClock = std::chrono::system_clock;
using SteadyTimePoint = SteadyClock::time_point;
using WallTimePoint = WallClock::time_point;
using SteadyNowFn = SteadyTimePoint (*)();
using WallNowFn = WallTimePoint (*)();

struct ClockSample {
  SteadyTimePoint steady;
  WallTimePoint wall;
};

struct ExpiryInfo {
  bool has_expiry = false;
  SteadyTimePoint steady_deadline {};
  int64_t wall_expiry_ms = 0;

  bool is_expired(SteadyTimePoint now) const noexcept {
    return has_expiry && now >= steady_deadline;
  }
};

namespace detail {

inline std::atomic<SteadyNowFn> &steady_override_slot() {
  static std::atomic<SteadyNowFn> slot {nullptr};
  return slot;
}

inline std::atomic<WallNowFn> &wall_override_slot() {
  static std::atomic<WallNowFn> slot {nullptr};
  return slot;
}

} // namespace detail

inline SteadyTimePoint steady_now() {
  const auto fn = detail::steady_override_slot().load(std::memory_order_acquire);
  return fn ? fn() : SteadyClock::now();
}

inline WallTimePoint wall_now() {
  const auto fn = detail::wall_override_slot().load(std::memory_order_acquire);
  return fn ? fn() : WallClock::now();
}

inline ClockSample sample_clocks() {
  return ClockSample {steady_now(), wall_now()};
}

inline int64_t wall_time_ms(WallTimePoint tp) {
  return std::chrono::duration_cast<std::chrono::milliseconds>(tp.time_since_epoch())
      .count();
}

inline int64_t steady_time_ms(SteadyTimePoint tp) {
  return std::chrono::duration_cast<std::chrono::milliseconds>(tp.time_since_epoch())
      .count();
}

inline int64_t ceil_wall_ms(WallTimePoint tp) {
  return std::chrono::ceil<std::chrono::milliseconds>(tp.time_since_epoch()).count();
}

inline void validate_ttl_ms(int64_t ttl_ms) {
  if (ttl_ms < 0) {
    throw std::invalid_argument("TTL must be non-negative");
  }
}

inline ExpiryInfo make_expiry(int64_t ttl_ms, const ClockSample &sample) {
  validate_ttl_ms(ttl_ms);
  if (ttl_ms == 0) {
    return ExpiryInfo {};
  }

  constexpr int64_t kMaxSteadyDurationMs =
      std::chrono::duration_cast<std::chrono::milliseconds>(SteadyClock::duration::max())
          .count();
  if (ttl_ms > kMaxSteadyDurationMs) {
    throw std::invalid_argument("TTL overflows steady_clock duration");
  }

  const auto ttl_steady = std::chrono::duration_cast<SteadyClock::duration>(
      std::chrono::milliseconds(ttl_ms));
  if (sample.steady > SteadyTimePoint::max() - ttl_steady) {
    throw std::invalid_argument("TTL overflows steady_clock deadline");
  }
  const SteadyTimePoint steady_deadline = sample.steady + ttl_steady;

  const int64_t wall_ceil_ms = ceil_wall_ms(sample.wall);
  if (wall_ceil_ms > 0 && ttl_ms > std::numeric_limits<int64_t>::max() - wall_ceil_ms) {
    throw std::invalid_argument("TTL overflows wall-clock expiration timestamp");
  }
  const int64_t expire_at_ms = wall_ceil_ms + ttl_ms;
  constexpr int64_t kMaxWallDurationMs =
      std::chrono::duration_cast<std::chrono::milliseconds>(WallClock::duration::max())
          .count();
  if (expire_at_ms <= 0 || expire_at_ms > kMaxWallDurationMs) {
    throw std::invalid_argument("TTL overflows system_clock deadline");
  }

  return ExpiryInfo {true, steady_deadline, expire_at_ms};
}

inline bool is_wall_expired(int64_t expire_at_ms, WallTimePoint now) {
  if (expire_at_ms == 0) {
    return false;
  }
  if (expire_at_ms < 0) {
    return true;
  }
  constexpr int64_t kMaxWallDurationMs =
      std::chrono::duration_cast<std::chrono::milliseconds>(WallClock::duration::max())
          .count();
  if (expire_at_ms > kMaxWallDurationMs) {
    return false;
  }
  const WallTimePoint deadline {std::chrono::milliseconds(expire_at_ms)};
  return now >= deadline;
}

inline std::optional<ExpiryInfo> recover_expiry(int64_t expire_at_ms,
                                                const ClockSample &sample) {
  if (expire_at_ms == 0) {
    return ExpiryInfo {};
  }
  if (is_wall_expired(expire_at_ms, sample.wall)) {
    return std::nullopt;
  }

  constexpr int64_t kMaxWallDurationMs =
      std::chrono::duration_cast<std::chrono::milliseconds>(WallClock::duration::max())
          .count();
  SteadyTimePoint steady_deadline = SteadyTimePoint::max();
  if (expire_at_ms <= kMaxWallDurationMs) {
    const WallTimePoint wall_deadline {std::chrono::milliseconds(expire_at_ms)};
    const auto remaining_wall = wall_deadline - sample.wall;
    const auto remaining_steady =
        std::chrono::ceil<SteadyClock::duration>(remaining_wall);
    if (remaining_steady <= SteadyTimePoint::max() - sample.steady) {
      steady_deadline = sample.steady + remaining_steady;
    }
  }
  return ExpiryInfo {true, steady_deadline, expire_at_ms};
}

class ScopedClockOverride {
public:
  ScopedClockOverride(SteadyNowFn steady_fn, WallNowFn wall_fn)
      : prev_steady_(detail::steady_override_slot().exchange(steady_fn,
                                                             std::memory_order_acq_rel)),
        prev_wall_(
            detail::wall_override_slot().exchange(wall_fn, std::memory_order_acq_rel)) {}

  ~ScopedClockOverride() {
    detail::steady_override_slot().store(prev_steady_, std::memory_order_release);
    detail::wall_override_slot().store(prev_wall_, std::memory_order_release);
  }

  ScopedClockOverride(const ScopedClockOverride &) = delete;
  ScopedClockOverride &operator=(const ScopedClockOverride &) = delete;

private:
  SteadyNowFn prev_steady_;
  WallNowFn prev_wall_;
};

} // namespace ttl
} // namespace db
} // namespace minkv
