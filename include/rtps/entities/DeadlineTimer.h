#ifndef RTPS_ENTITIES_DEADLINETIMER_H
#define RTPS_ENTITIES_DEADLINETIMER_H

#include "rtps/entities/QosTime.h"

#include <cstdint>

namespace rtps {

// Deadline QoS state of one Reader or Writer. The owner serializes access.
//
// A sample restarts the deadline period, and the QoS monitor polls for periods
// that ran out. Both count missed periods, so a sample that arrives late but
// before the next poll still leaves its missed deadline counted and reported.
class DeadlineTimer {
public:
  // A new sample at nowMs. The first sample starts the timer.
  void onSample(uint32_t nowMs, uint32_t periodMs) {
    if (periodMs == 0) {
      m_armed = false;
      return;
    }
    if (m_armed) {
      recordMissed(deadlineMissedPeriods(nowMs, m_nextDeadlineMs, periodMs));
    }
    m_nextDeadlineMs = nowMs + periodMs;
    m_armed = true;
  }

  // Called by the QoS monitor. Returns true when missed deadlines were counted
  // since the last report, so the owner runs its callback once.
  bool poll(uint32_t nowMs, uint32_t periodMs) {
    if (periodMs != 0 && m_armed) {
      const uint32_t missed =
          deadlineMissedPeriods(nowMs, m_nextDeadlineMs, periodMs);
      recordMissed(missed);
      m_nextDeadlineMs += missed * periodMs;
    }
    const bool report = m_reportPending;
    m_reportPending = false;
    return report;
  }

  uint32_t missedCount() const { return m_missedCount; }

private:
  void recordMissed(uint32_t periods) {
    if (periods == 0) {
      return;
    }
    m_missedCount += periods;
    m_reportPending = true;
  }

  uint32_t m_nextDeadlineMs = 0;
  uint32_t m_missedCount = 0;
  bool m_armed = false;
  bool m_reportPending = false;
};

} // namespace rtps

#endif // RTPS_ENTITIES_DEADLINETIMER_H
