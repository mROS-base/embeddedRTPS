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

#ifndef RTPS_SEDPAGENT_H
#define RTPS_SEDPAGENT_H

#include "rtps/discovery/BuiltInEndpoints.h"
#include "rtps/discovery/TopicData.h"
#include "rtps/utils/Lock.h"

namespace rtps {

class Participant;
class ReaderCacheChange;
class Writer;
class Reader;

class SEDPAgent {
public:
  ~SEDPAgent();
  // False if the mutex could not be created. May be called again after that.
  bool init(Participant &part, const BuiltInEndpoints &endpoints);
  // Announce a local endpoint and match it. False when the announcement could
  // not be serialized or queued; then nothing is matched.
  bool addWriter(Writer &writer);
  bool addReader(Reader &reader);
  // The steps of addWriter()/addReader(), for callers holding the SEDP lock
  // (inside runExclusive()).
  bool announceWriterLocked(const Writer &writer);
  bool announceReaderLocked(const Reader &reader);
  void tryMatchUnmatchedEndpointsLocked();
  void registerOnNewPublisherMatchedCallback(void (*callback)(void *arg),
                                             void *args);
  void registerOnNewSubscriberMatchedCallback(void (*callback)(void *arg),
                                              void *args);
  void removeUnmatchedEntitiesOfParticipant(const GuidPrefix_t &guidPrefix);
  // Only with the SEDP lock held, inside runExclusive().
  void removeUnmatchedEntitiesOfParticipantLocked(
      const GuidPrefix_t &guidPrefix);
  // Runs fn with the SEDP lock held: no announcement is processed and no
  // endpoint is matched until fn returns. Lock order: SPDP, SEDP, Participant.
  template <class Fn> auto runExclusive(Fn fn) -> decltype(fn()) {
    Lock lock{m_mutex};
    return fn();
  }
  // Legacy names: these now report the bounded discovered-endpoint
  // registries, which intentionally retain endpoints after matching.
  uint32_t getNumRemoteUnmatchedReaders();
  uint32_t getNumRemoteUnmatchedWriters();
  void tryMatchUnmatchedEndpoints();

protected: // For testing purposes
  void onNewPublisher(const TopicData &writerData);
  void onNewSubscriber(const TopicData &writerData);

private:
  bool announceEndpointLocked(Writer *sedpWriter, const TopicData &attributes,
                              const char *operation);
  Participant *m_part;
  sys_mutex_t m_mutex;
  bool m_mutexCreated = false;
  uint8_t m_buffer[2048]; // Jazzy SEDP carries type information and is larger than 600 B
                         // (FastDDS gives too many options)
  BuiltInEndpoints m_endpoints;
  /*
   * If we add readers later on, remote participants will not send matching
   * writer proxies again (and vice versa). This is done only once during
   * discovery. Therefore, we need to keep track of remote endpoints. Topic and
   * type are represented as hash values to save memory.
   */
  MemoryPool<TopicDataCompressed, Config::MAX_NUM_UNMATCHED_REMOTE_WRITERS>
      m_unmatchedRemoteWriters;
  MemoryPool<TopicDataCompressed, Config::MAX_NUM_UNMATCHED_REMOTE_READERS>
      m_unmatchedRemoteReaders;

  void addUnmatchedRemoteWriter(const TopicData &writerData);
  bool removeDisposedEndpoint(const ReaderCacheChange &change, bool isWriter);
  void addUnmatchedRemoteReader(const TopicData &readerData);

  void (*mfp_onNewPublisherCallback)(void *arg) = nullptr;
  void *m_onNewPublisherArgs = nullptr;
  void (*mfp_onNewSubscriberCallback)(void *arg) = nullptr;
  void *m_onNewSubscriberArgs = nullptr;

  static void receiveCallbackPublisher(void *callee,
                                       const ReaderCacheChange &cacheChange);
  static void receiveCallbackSubscriber(void *callee,
                                        const ReaderCacheChange &cacheChange);
  void onNewPublisher(const ReaderCacheChange &change);
  void onNewSubscriber(const ReaderCacheChange &change);
};
} // namespace rtps

#endif // RTPS_SEDPAGENT_H
