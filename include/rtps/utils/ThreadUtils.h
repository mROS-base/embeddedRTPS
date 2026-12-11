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

namespace rtps {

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
