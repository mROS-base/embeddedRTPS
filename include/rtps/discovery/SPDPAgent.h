/*
The MIT License
Copyright (c) 2019 Lehrstuhl Informatik 11 - RWTH Aachen University
Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:
The above copyright notice and this permission notice shall be included in
all copies or substantial portions of the Software.
THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
THE SOFTWARE

This file is part of embeddedRTPS.

Author: i11 - Embedded Software, RWTH Aachen University
*/

#ifndef RTPS_SPDP_H
#define RTPS_SPDP_H

#include "lwip/sys.h"

#include <atomic>
#include "rtps/common/types.h"
#include "rtps/config.h"
#include "rtps/discovery/StaticPeerDiscovery.h"
#include "rtps/discovery/BuiltInEndpoints.h"
#include "rtps/discovery/ParticipantProxyData.h"
#include "ucdr/microcdr.h"

#if SPDP_VERBOSE && RTPS_GLOBAL_VERBOSE
#include "rtps/utils/printutils.h"
#define SPDP_LOG(...)                                                          \
  if (true) {                                                                  \
    printf("[SPDP] ");                                                         \
    printf(__VA_ARGS__);                                                       \
    printf("\n");                                                              \
  }
#else
#define SPDP_LOG(...) //
#endif

namespace rtps {
class Participant;
class Writer;
class Reader;
class ReaderCacheChange;

class SPDPAgent {
public:
  ~SPDPAgent();
  // False if the mutex or semaphore could not be created. May be called again
  // after that.
  bool init(Participant &participant, BuiltInEndpoints &endpoints);
  // False if the announcement task could not be created.
  bool start();
  // Returns after the announcement task has exited, so the caller may destroy
  // the endpoints it uses. Not for concurrent calls from several tasks.
  void stop();

private:
  Participant *mp_participant = nullptr;
  BuiltInEndpoints m_buildInEndpoints;
  std::atomic<bool> m_running{false};
  // Set before the task is created and cleared by the task as its last access
  // to this agent; stop() waits for it (lwIP has no join).
  std::atomic<bool> m_taskActive{false};
  // Signalled by stop() to end the wait between announcements early.
  sys_sem_t m_wakeSem;
  bool m_wakeSemValid = false;
  std::array<uint8_t, 400> m_outputBuffer{}; // TODO check required size
  std::array<uint8_t, 1024> m_inputBuffer{}; // Jazzy (Fast DDS 2.14) SPDP is ~600 B
  ParticipantProxyData m_proxyDataBuffer{};
  ucdrBuffer m_microbuffer{};
  uint8_t m_cycleHB = 0;

  sys_mutex_t m_mutex;
  bool initialized = false;
  static void receiveCallback(void *callee,
                              const ReaderCacheChange &cacheChange);
  void handleSPDPPackage(const ReaderCacheChange &cacheChange);
  void configureEndianessAndOptions(ucdrBuffer &buffer);
  void processProxyData();
  bool addProxiesForBuiltInEndpoints();
  void bindRemoteBuiltinEndpoints(const LocatorIPv4 &locator);

  void addInlineQos();
  void addParticipantParameters();
  void endCurrentList();
#if RTPS_STATIC_PEER_DISCOVERY
  void sendSpdpUnicast();
  void registerSedpBuiltinEndpoints();
  void updateSedpEndpointProxies(bool reachableByAdvertisedLocator);
#endif

  static void runBroadcast(void *args);
};
} // namespace rtps

#endif // RTPS_SPDP_H
