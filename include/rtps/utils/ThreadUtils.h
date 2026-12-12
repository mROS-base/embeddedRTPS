#ifndef RTPS_UTILS_THREADUTILS_H
#define RTPS_UTILS_THREADUTILS_H

#include "lwip/sys.h"
#include "rtps/config.h"
#if defined(ESP_PLATFORM)
// ESP-IDF: include FreeRTOS directly rather than relying on the lwIP port to
// pull it in, so exitCurrentThread() can never silently fall back to
// returning (ESP-IDF aborts when a task returns).
#include "freertos/FreeRTOS.h"
#include "freertos/task.h"
#endif

#include <atomic>
#include <cstdint>

namespace rtps {

// Sleep between checks while waiting for a task to end. At least one tick of
// a 100 Hz FreeRTOS tick: shorter sleeps can round to zero ticks and not
// yield, so a waiting task with a higher priority would starve the one it
// waits for.
constexpr uint32_t THREAD_EXIT_POLL_MS = 10;

// Waits until a task has cleared its active flag as its last access to the
// object that owns the flag (lwIP has no join).
inline void waitForThreadExit(const std::atomic<bool> &active) {
  while (active.load(std::memory_order_acquire)) {
    sys_msleep(THREAD_EXIT_POLL_MS);
  }
}

// sys_thread_new() reports a failed task creation with a null handle.
inline bool threadCreated(sys_thread_t thread) {
  return !(thread == sys_thread_t{});
}

// Call as the last statement of a thread entry function. A FreeRTOS task must
// not return from its entry function (ESP-IDF aborts when one does), so the
// task deletes itself instead. INC_FREERTOS_H is the include guard of the real
// FreeRTOS.h, which the FreeRTOS lwIP ports include; ports that only emulate
// FreeRTOS names on top of CMSIS (mros2-posix) end the thread by returning.
inline void exitCurrentThread() {
#if defined(OS_IS_FREERTOS) && defined(INC_FREERTOS_H)
  vTaskDelete(nullptr);
#endif
}

} // namespace rtps

#endif // RTPS_UTILS_THREADUTILS_H
