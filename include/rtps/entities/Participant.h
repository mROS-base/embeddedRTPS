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

#ifndef RTPS_PARTICIPANT_H
#define RTPS_PARTICIPANT_H

#include "rtps/common/types.h"
#include "rtps/config.h"
#include "rtps/discovery/SEDPAgent.h"
#include "rtps/discovery/SPDPAgent.h"
#include "rtps/messages/MessageReceiver.h"

namespace rtps {

class Writer;
class Reader;
class ReaderCacheChange;
struct SubmessageHeartbeat;
struct SubmessageGap;

class Participant {
public:
  GuidPrefix_t m_guidPrefix;
  ParticipantId_t m_participantId;

  Participant();
  explicit Participant(const GuidPrefix_t &guidPrefix,
                       ParticipantId_t participantId);

  // Not allowed because the message receiver contains a pointer to the
  // participant
  Participant(const Participant &) = delete;
  Participant(Participant &&) = delete;
  Participant &operator=(const Participant &) = delete;
  Participant &operator=(Participant &&) = delete;

  ~Participant();
  bool isValid();

  void reuse(const GuidPrefix_t &guidPrefix, ParticipantId_t participantId);

  std::array<uint8_t, 3> getNextUserEntityKey();

  // Actually the only two function that should be used by the user
  bool registerOnNewPublisherMatchedCallback(void (*callback)(void *arg),
                                             void *args);
  bool registerOnNewSubscriberMatchedCallback(void (*callback)(void *arg),
                                              void *args);

  //! Not-thread-safe function to add a writer
  Writer *addWriter(Writer *writer);
  bool isWritersFull();

  //! Not-thread-safe function to add a reader
  Reader *addReader(Reader *reader);
  bool isReadersFull();

  //! (Probably) Thread safe if writers cannot be removed
  Writer *getWriter(EntityId_t id) const;
  Writer *getMatchingWriter(const TopicData &topicData) const;
  Writer *getMatchingWriter(const TopicDataCompressed &topicData) const;

  //! (Probably) Thread safe if readers cannot be removed
  Reader *getReader(EntityId_t id) const;
  Reader *getReaderByWriterId(const Guid_t &guid) const;
  template <class Callback>
  void forEachReader(Callback callback) const {
    for (uint8_t index = 0; index < m_numReaders; ++index) {
      if (m_readers[index] != nullptr) {
        callback(*m_readers[index]);
      }
    }
  }
  template <class Callback>
  void forEachWriter(Callback callback) const {
    for (uint8_t index = 0; index < m_numWriters; ++index) {
      if (m_writers[index] != nullptr) {
        callback(*m_writers[index]);
      }
    }
  }
  uint32_t deliverChangeToReaders(const ReaderCacheChange &change);
  uint32_t deliverHeartbeatToReaders(const SubmessageHeartbeat &heartbeat,
                                     const GuidPrefix_t &sourcePrefix);
  uint32_t deliverGapToReaders(const SubmessageGap &gap,
                               const GuidPrefix_t &sourcePrefix);
  Reader *getMatchingReader(const TopicData &topicData) const;
  Reader *getMatchingReader(const TopicDataCompressed &topicData) const;

  bool addNewRemoteParticipant(const ParticipantProxyData &remotePart);
  bool removeRemoteParticipant(const GuidPrefix_t &prefix);
  void removeAllEntitiesOfParticipant(const GuidPrefix_t &prefix);
  // Unmatch one remote endpoint that its participant disposed.
  void removeRemoteWriter(const Guid_t &writerGuid);
  void removeRemoteReader(const Guid_t &readerGuid);
  void tryMatchDiscoveredEndpoints();
  const ParticipantProxyData *findRemoteParticipant(const GuidPrefix_t &prefix);
  void refreshRemoteParticipantLiveliness(const GuidPrefix_t &prefix);
  // Apply a ParticipantMessageData liveliness assertion from prefix.
  void assertRemoteLiveliness(const GuidPrefix_t &prefix,
                              uint32_t participantMessageKind);
  // Publish a ParticipantMessageData liveliness assertion of this
  // participant through its Reliable built-in writer.
  bool assertLiveliness(uint32_t participantMessageKind);
  // Calls callback(const ParticipantProxyData &) for every discovered
  // remote participant, under the participant lock.
  template <class Callback> void forEachRemoteParticipant(Callback callback) {
    Lock lock{m_mutex};
    for (const auto &remote : m_remoteParticipants) {
      callback(remote);
    }
  }
  uint32_t getRemoteParticipantCount();
  MessageReceiver *getMessageReceiver();
  void addHeartbeat(GuidPrefix_t sourceGuidPrefix);
  bool checkAndResetHeartbeats();

  bool hasReaderWithMulticastLocator(ip4_addr_t address);

  // False if the SPDP or SEDP agent could not be initialized; then nothing
  // is registered.
  bool addBuiltInEndpoints(BuiltInEndpoints &endpoints);
  void newMessage(const uint8_t *data, DataSize_t size);

  SPDPAgent &getSPDPAgent();

  // Writer GUID → Reader lookup table for StatelessReader fallback.
  // Populated when SEDP matches a remote writer to a local reader.
  // Used when DATA submessage has readerId=ENTITYID_UNKNOWN and
  // knowWriterId() fails (e.g. SEDP message lost).
  void addWriterToReaderMapping(const Guid_t &writerGuid, Reader *reader);
  void removeWriterToReaderMappings(const GuidPrefix_t &guidPrefix);
  void removeWriterToReaderMapping(const Guid_t &writerGuid);
  Reader *lookupReaderByWriterGuid(const Guid_t &writerGuid) const;

private:
  template <class Endpoint, class Array, class Count>
  static bool registerEndpoint(Array &endpoints, Count &count,
                               Endpoint *endpoint) {
    if (count == endpoints.size()) {
      return false;
    }
    endpoints[count++] = endpoint;
    return true;
  }
  bool removeRemoteParticipant(const GuidPrefix_t &prefix, bool onlyIfExpired);
  bool takeRemoteParticipant(const GuidPrefix_t &prefix, bool onlyIfExpired);
  friend class SizeInspector;
  MessageReceiver m_receiver;
  bool m_hasBuilInEndpoints = false;
  Writer *m_participantMessageWriter = nullptr;
  static void receiveParticipantMessage(void *callee,
                                        const ReaderCacheChange &change);
  std::array<uint8_t, 3> m_nextUserEntityId{{0, 0, 1}};
  std::array<Writer *, Config::NUM_WRITERS_PER_PARTICIPANT> m_writers{};
  uint8_t m_numWriters = 0;
  std::array<Reader *, Config::NUM_READERS_PER_PARTICIPANT> m_readers{};
  uint8_t m_numReaders = 0;

  // Lock order: SPDPAgent -> SEDPAgent -> Participant::m_mutex ->
  // m_mappingMutex. Never take the SEDP lock while holding m_mutex.
  sys_mutex_t m_mutex;
  MemoryPool<ParticipantProxyData, Config::SPDP_MAX_NUMBER_FOUND_PARTICIPANTS>
      m_remoteParticipants;

  SPDPAgent m_spdpAgent;
  SEDPAgent m_sedpAgent;

  // Writer GUID → Reader mapping table (for StatelessReader fallback)
  static const uint8_t MAX_WRITER_READER_MAPPINGS =
      Config::NUM_STATELESS_READERS;
  template <class Predicate>
  void removeWriterToReaderMappingsIf(Predicate shouldRemove);
  struct WriterReaderMapping {
    Guid_t writerGuid;
    Reader *reader;
  };
  std::array<WriterReaderMapping, MAX_WRITER_READER_MAPPINGS>
      m_writerReaderMappings{};
  uint8_t m_numWriterReaderMappings = 0;
  // Innermost lock: guards only the mapping table and is never held while
  // taking another lock.
  mutable sys_mutex_t m_mappingMutex;
};
} // namespace rtps

#endif // RTPS_PARTICIPANT_H
