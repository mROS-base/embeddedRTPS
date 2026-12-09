#ifndef RTPS_LIVELINESS_STATE_H
#define RTPS_LIVELINESS_STATE_H

#include "rtps/entities/QosTime.h"

#include <cstdint>

namespace rtps {

enum class LivelinessTransition {
  NONE,
  LOST,
  RECOVERED,
};

inline LivelinessTransition evaluateLivelinessTransition(
    bool monitoringEnabled, bool stateInitialized, bool hasActivity,
    bool previousAlive, bool currentAlive) {
  if (!monitoringEnabled || !stateInitialized || !hasActivity ||
      previousAlive == currentAlive) {
    return LivelinessTransition::NONE;
  }
  return previousAlive ? LivelinessTransition::LOST
                       : LivelinessTransition::RECOVERED;
}

// Liveliness of one matched remote Writer, as seen by a local Reader. Each
// WriterProxy keeps its own state so activity from one Writer can never
// keep another Writer's lease alive.
struct WriterLivelinessState {
  bool hasActivity = false;
  bool alive = false;
  uint32_t lastAssertMs = 0;

  // Called for DATA, HEARTBEAT or a participant liveliness message that
  // asserts this Writer. The first assertion only starts tracking; a
  // RECOVERED transition is reported by update().
  void assertAt(uint32_t nowMs) {
    lastAssertMs = nowMs;
    if (!hasActivity) {
      hasActivity = true;
      alive = true;
    }
  }

  bool isAlive(uint32_t leaseMs, uint32_t nowMs) const {
    return hasActivity && qosLeaseAlive(lastAssertMs, leaseMs, nowMs);
  }

  LivelinessTransition update(uint32_t leaseMs, uint32_t nowMs) {
    const bool current = qosLeaseAlive(lastAssertMs, leaseMs, nowMs);
    const auto transition = evaluateLivelinessTransition(
        leaseMs > 0, hasActivity, hasActivity, alive, current);
    if (transition != LivelinessTransition::NONE) {
      alive = current;
    }
    return transition;
  }
};

// A local Writer with a finite lease asserts itself on the wire at half the
// lease, so one lost assertion does not expire the remote Reader's lease.
inline uint32_t livelinessAssertionPeriodMs(uint32_t leaseMs) {
  return leaseMs / 2 == 0 ? 1 : leaseMs / 2;
}

inline bool livelinessAssertionDue(bool hasAsserted, uint32_t lastAssertMs,
                                   uint32_t leaseMs, uint32_t nowMs) {
  if (leaseMs == 0) {
    return false;
  }
  return !hasAsserted ||
         static_cast<uint32_t>(nowMs - lastAssertMs) >=
             livelinessAssertionPeriodMs(leaseMs);
}

}  // namespace rtps

#endif  // RTPS_LIVELINESS_STATE_H
