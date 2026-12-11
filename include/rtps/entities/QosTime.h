#ifndef RTPS_QOS_TIME_H
#define RTPS_QOS_TIME_H

#include <cstdint>

namespace rtps {

constexpr uint32_t rtpsFractionFromMilliseconds(uint32_t milliseconds) {
  return static_cast<uint32_t>(
      (static_cast<uint64_t>(milliseconds % 1000) * (UINT64_C(1) << 32) +
       500) /
      1000);
}

inline bool qosTimeReached(uint32_t nowMs, uint32_t targetMs) {
  return static_cast<int32_t>(nowMs - targetMs) >= 0;
}

inline uint32_t deadlineMissedPeriods(uint32_t nowMs, uint32_t nextDeadlineMs,
                                      uint32_t periodMs) {
  if (periodMs == 0 || !qosTimeReached(nowMs, nextDeadlineMs)) {
    return 0;
  }
  return 1 + static_cast<uint32_t>((nowMs - nextDeadlineMs) / periodMs);
}

// An RTPS Duration_t (seconds, 2^-32 fractions) in milliseconds, 0 for
// DURATION_INFINITE (0x7fffffff s) or anything that does not fit.
inline uint32_t qosDurationToMs(uint32_t seconds, uint32_t fraction) {
  constexpr uint32_t kInfiniteSeconds = 0x7fffffff;
  if (seconds >= kInfiniteSeconds || seconds > UINT32_MAX / 1000 - 1) {
    return 0;
  }
  // Round to nearest: rtpsFractionFromMilliseconds() rounds its fraction, so
  // the millisecond value a peer configured comes back unchanged.
  const uint64_t fractionMs =
      (static_cast<uint64_t>(fraction) * 1000 + 0x80000000ull) >> 32;
  return seconds * 1000 + static_cast<uint32_t>(fractionMs);
}

inline bool qosLeaseAlive(uint32_t lastActivityMs, uint32_t leaseMs,
                          uint32_t nowMs) {
  return leaseMs == 0 ||
         static_cast<uint32_t>(nowMs - lastActivityMs) < leaseMs;
}

} // namespace rtps

#endif // RTPS_QOS_TIME_H
