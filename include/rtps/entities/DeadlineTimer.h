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
//
// Time is kept as the 64-bit time elapsed since the period started, advanced
// by the unsigned difference between calls. Every period that fits in
// uint32_t works, across the wrap of the millisecond clock, as long as the
// calls are less than 2^32 ms (about 49 days) apart; the QoS monitor polls
// every few milliseconds.
class DeadlineTimer {
public:
  // A new sample at nowMs. The first sample starts the timer.
  void onSample(uint32_t nowMs, uint32_t periodMs) {
    if (periodMs == 0) {
      m_armed = false;
      return;
    }
    if (m_armed) {
      advance(nowMs);
      recordMissed(deadlineMissedPeriods(m_elapsedMs, periodMs));
    }
    m_lastMs = nowMs;
    m_elapsedMs = 0;
    m_armed = true;
  }

  // Called by the QoS monitor. Returns true when missed deadlines were counted
  // since the last report, so the owner runs its callback once.
  bool poll(uint32_t nowMs, uint32_t periodMs) {
    if (periodMs != 0 && m_armed) {
      advance(nowMs);
      const uint32_t missed = deadlineMissedPeriods(m_elapsedMs, periodMs);
      recordMissed(missed);
      // The next deadline stays on the grid of the period that started with
      // the last sample.
      m_elapsedMs -= static_cast<uint64_t>(missed) * periodMs;
    }
    const bool report = m_reportPending;
    m_reportPending = false;
    return report;
  }

  uint32_t missedCount() const { return m_missedCount; }

private:
  void advance(uint32_t nowMs) {
    m_elapsedMs += static_cast<uint32_t>(nowMs - m_lastMs);
    m_lastMs = nowMs;
  }

  void recordMissed(uint32_t periods) {
    if (periods == 0) {
      return;
    }
    m_missedCount += periods;
    m_reportPending = true;
  }

  uint64_t m_elapsedMs = 0;
  uint32_t m_lastMs = 0;
  uint32_t m_missedCount = 0;
  bool m_armed = false;
  bool m_reportPending = false;
};

} // namespace rtps

#endif // RTPS_ENTITIES_DEADLINETIMER_H
