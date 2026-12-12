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

// Lease a Reader applies to one matched Writer: the Writer's offered lease,
// which matching guarantees is no longer than the requested one, so a lost
// Writer is reported when its own lease runs out. 0 (infinite) when the
// Reader does not monitor liveliness.
inline uint32_t writerLeaseMs(uint32_t requestedLeaseMs,
                              uint32_t offeredLeaseMs) {
  if (requestedLeaseMs == 0) {
    return 0;
  }
  if (offeredLeaseMs == 0 || offeredLeaseMs > requestedLeaseMs) {
    return requestedLeaseMs;
  }
  return offeredLeaseMs;
}

// DATA asserts the liveliness of its Writer whatever the kind. A HEARTBEAT
// asserts an AUTOMATIC Writer, and any Writer when it carries the liveliness
// flag (a manual assertion, DDSI-RTPS 8.3.7.5). A plain HEARTBEAT of a
// MANUAL_BY_* Writer is not an assertion.
inline bool heartbeatAssertsWriter(bool livelinessFlag,
                                   uint32_t offeredLivelinessKind) {
  return livelinessFlag || offeredLivelinessKind == 0; // AUTOMATIC
}

// A local Writer with a finite lease asserts itself on the wire every quarter
// of the lease: a ParticipantMessage for the participant, and a HEARTBEAT to
// its Reliable Readers. The remote Reader's lease then runs out only when
// about three assertions in a row are lost. At half the lease, one lost
// assertion plus some jitter was enough on a lossy link.
constexpr uint32_t LIVELINESS_ASSERTIONS_PER_LEASE = 4;
inline uint32_t livelinessAssertionPeriodMs(uint32_t leaseMs) {
  const uint32_t period = leaseMs / LIVELINESS_ASSERTIONS_PER_LEASE;
  return period == 0 ? 1 : period;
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
