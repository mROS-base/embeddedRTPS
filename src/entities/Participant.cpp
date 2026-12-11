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

#include "rtps/entities/Participant.h"

#include "rtps/entities/MatchedReaderDispatch.h"
#include "rtps/entities/Reader.h"
#include "rtps/entities/Writer.h"
#include "rtps/messages/MessageReceiver.h"
#include "rtps/messages/ParticipantMessage.h"
#include "rtps/utils/Log.h"

#if PARTICIPANT_VERBOSE && RTPS_GLOBAL_VERBOSE
#define PARTICIPANT_LOG(...)                                                   \
  if (true) {                                                                  \
    printf("[Participant] ");                                                  \
    printf(__VA_ARGS__);                                                       \
    printf("\n");                                                              \
  }
#else
#define PARTICIPANT_LOG(...) //
#endif

using rtps::Participant;

Participant::Participant()
    : m_guidPrefix(GUIDPREFIX_UNKNOWN), m_participantId(PARTICIPANT_ID_INVALID),
      m_receiver(this) {
  if (sys_mutex_new(&m_mutex) != ERR_OK ||
      sys_mutex_new(&m_mappingMutex) != ERR_OK) {
    while (1)
      ;
  }
}
Participant::Participant(const GuidPrefix_t &guidPrefix,
                         ParticipantId_t participantId)
    : m_guidPrefix(guidPrefix), m_participantId(participantId),
      m_receiver(this) {
  if (sys_mutex_new(&m_mutex) != ERR_OK ||
      sys_mutex_new(&m_mappingMutex) != ERR_OK) {
    while (1)
      ;
  }
}

Participant::~Participant() { m_spdpAgent.stop(); }

void Participant::reuse(const GuidPrefix_t &guidPrefix,
                        ParticipantId_t participantId) {
  m_guidPrefix = guidPrefix;
  m_participantId = participantId;
}

bool Participant::isValid() {
  return m_participantId != PARTICIPANT_ID_INVALID;
}

std::array<uint8_t, 3> Participant::getNextUserEntityKey() {
  const auto result = m_nextUserEntityId;

  ++m_nextUserEntityId[2];
  if (m_nextUserEntityId[2] == 0) {
    ++m_nextUserEntityId[1];
    if (m_nextUserEntityId[1] == 0) {
      ++m_nextUserEntityId[0];
    }
  }
  return result;
}

bool Participant::registerOnNewPublisherMatchedCallback(
    void (*callback)(void *arg), void *args) {
  if (!m_hasBuilInEndpoints) {
    return false;
  }

  m_sedpAgent.registerOnNewPublisherMatchedCallback(callback, args);
  return true;
}

bool Participant::registerOnNewSubscriberMatchedCallback(
    void (*callback)(void *arg), void *args) {
  if (!m_hasBuilInEndpoints) {
    return false;
  }

  m_sedpAgent.registerOnNewSubscriberMatchedCallback(callback, args);
  return true;
}

rtps::Writer *Participant::addWriter(Writer *pWriter) {
  if (pWriter == nullptr) {
    return nullptr;
  }
  if (!m_hasBuilInEndpoints) {
    return registerEndpoint(m_writers, m_numWriters, pWriter) ? pWriter : nullptr;
  }
  // Announce, register and match in one SEDP critical section. The endpoint
  // is registered only after its announcement was queued, so a failed
  // announcement leaves nothing behind and the caller gets nullptr.
  const bool added = m_sedpAgent.runExclusive([&]() {
    if (m_numWriters == m_writers.size() ||
        !m_sedpAgent.announceWriterLocked(*pWriter)) {
      return false;
    }
    registerEndpoint(m_writers, m_numWriters, pWriter);
    m_sedpAgent.tryMatchUnmatchedEndpointsLocked();
    return true;
  });
  return added ? pWriter : nullptr;
}

bool Participant::isWritersFull() { return m_numWriters == m_writers.size(); }

rtps::Reader *Participant::addReader(Reader *pReader) {
  if (pReader == nullptr) {
    return nullptr;
  }
  if (!m_hasBuilInEndpoints) {
    return registerEndpoint(m_readers, m_numReaders, pReader) ? pReader : nullptr;
  }
  const bool added = m_sedpAgent.runExclusive([&]() {
    if (m_numReaders == m_readers.size() ||
        !m_sedpAgent.announceReaderLocked(*pReader)) {
      return false;
    }
    registerEndpoint(m_readers, m_numReaders, pReader);
    m_sedpAgent.tryMatchUnmatchedEndpointsLocked();
    return true;
  });
  return added ? pReader : nullptr;
}

bool Participant::isReadersFull() { return m_numReaders == m_readers.size(); }

rtps::Writer *Participant::getWriter(EntityId_t id) const {
  for (uint8_t i = 0; i < m_numWriters; ++i) {
    if (m_writers[i]->m_attributes.endpointGuid.entityId == id) {
      return m_writers[i];
    }
  }
  return nullptr;
}

rtps::Reader *Participant::getReader(EntityId_t id) const {
  for (uint8_t i = 0; i < m_numReaders; ++i) {
    if (m_readers[i]->m_attributes.endpointGuid.entityId == id) {
      return m_readers[i];
    }
  }
  return nullptr;
}

rtps::Reader *Participant::getReaderByWriterId(const Guid_t &guid) const {
  // First pass: find reader with matching WriterProxy (StatefulReader/StatelessReader)
  for (uint8_t i = 0; i < m_numReaders; ++i) {
    if (m_readers[i]->knowWriterId(guid)) {
      return m_readers[i];
    }
  }
  // Second pass: lookup table (SEDP-matched but knowWriterId() missed)
  Reader *lookupResult = lookupReaderByWriterGuid(guid);
  if (lookupResult != nullptr) {
    return lookupResult;
  }
  // Third pass: sole-user-Reader fallback (no SEDP match at all).
  // DATA carries no topic name, so choosing one of multiple unmatched Readers
  // would violate topic isolation. Built-in Readers are never candidates.
  if (!Config::ALLOW_UNMATCHED_USER_READER_FALLBACK) {
    return nullptr;
  }
  return selectSoleEligibleReader(
      m_readers, m_numReaders, [](Reader &candidate) {
        const EntityKind_t kind =
            candidate.m_attributes.endpointGuid.entityId.entityKind;
        const bool userReader =
            kind == EntityKind_t::USER_DEFINED_READER_WITH_KEY ||
            kind == EntityKind_t::USER_DEFINED_READER_WITHOUT_KEY;
        return userReader && candidate.isInitialized() &&
               candidate.getNumMatchedWriters() == 0;
      });
}

uint32_t Participant::deliverChangeToReaders(
    const ReaderCacheChange &change) {
  uint32_t delivered = dispatchMatchedReaders(
      m_readers, m_numReaders,
      [&](Reader &reader) { return reader.knowWriterId(change.writerGuid); },
      [&](Reader &reader) { reader.newChange(change); });
  if (delivered == 0) {
    Reader *fallback = getReaderByWriterId(change.writerGuid);
    if (fallback != nullptr) {
      fallback->newChange(change);
      delivered = 1;
    }
  }
  return delivered;
}

uint32_t Participant::deliverHeartbeatToReaders(
    const SubmessageHeartbeat &heartbeat,
    const GuidPrefix_t &sourcePrefix) {
  const Guid_t writerGuid{sourcePrefix, heartbeat.writerId};
  uint32_t routed = dispatchMatchedReaders(
      m_readers, m_numReaders,
      [&](Reader &reader) { return reader.knowWriterId(writerGuid); },
      [&](Reader &reader) {
        reader.onNewHeartbeat(heartbeat, sourcePrefix);
      });
  if (routed == 0) {
    Reader *fallback = getReaderByWriterId(writerGuid);
    if (fallback != nullptr) {
      fallback->onNewHeartbeat(heartbeat, sourcePrefix);
      routed = 1;
    }
  }
  return routed;
}

uint32_t Participant::deliverGapToReaders(
    const SubmessageGap &gap, const GuidPrefix_t &sourcePrefix) {
  const Guid_t writerGuid{sourcePrefix, gap.writerId};
  uint32_t delivered = 0;
  const uint32_t matched = dispatchMatchedReaders(
      m_readers, m_numReaders,
      [&](Reader &reader) { return reader.knowWriterId(writerGuid); },
      [&](Reader &reader) {
        if (reader.onNewGap(gap, sourcePrefix)) {
          ++delivered;
        }
      });
  if (matched == 0) {
    Reader *fallback = getReaderByWriterId(writerGuid);
    if (fallback != nullptr && fallback->onNewGap(gap, sourcePrefix)) {
      delivered = 1;
    }
  }
  return delivered;
}

void Participant::addWriterToReaderMapping(const Guid_t &writerGuid,
                                          Reader *reader) {
  if (reader == nullptr) {
    return;
  }
  Lock lock{m_mappingMutex};
  // Check if mapping already exists
  for (uint8_t i = 0; i < m_numWriterReaderMappings; ++i) {
    if (m_writerReaderMappings[i].writerGuid == writerGuid) {
      m_writerReaderMappings[i].reader = reader;
      return;
    }
  }
  // Add new mapping
  if (m_numWriterReaderMappings < MAX_WRITER_READER_MAPPINGS) {
    m_writerReaderMappings[m_numWriterReaderMappings++] = {writerGuid, reader};
    PARTICIPANT_LOG("Added writer→reader mapping: writer=[%02x%02x%02x%02x%02x%02x%02x%02x%02x%02x%02x.%02x%02x%02x]\n",
                    writerGuid.prefix.id[0], writerGuid.prefix.id[1],
                    writerGuid.prefix.id[2], writerGuid.prefix.id[3],
                    writerGuid.prefix.id[4], writerGuid.prefix.id[5],
                    writerGuid.prefix.id[6], writerGuid.prefix.id[7],
                    writerGuid.prefix.id[8], writerGuid.prefix.id[9],
                    writerGuid.prefix.id[10],
                    writerGuid.entityId.entityKey[0],
                    writerGuid.entityId.entityKey[1],
                    writerGuid.entityId.entityKey[2]);
  }
}

template <class Predicate>
void Participant::removeWriterToReaderMappingsIf(Predicate shouldRemove) {
  Lock lock{m_mappingMutex};
  uint8_t writeIdx = 0;
  for (uint8_t readIdx = 0; readIdx < m_numWriterReaderMappings; ++readIdx) {
    if (!shouldRemove(m_writerReaderMappings[readIdx].writerGuid)) {
      if (writeIdx != readIdx) {
        m_writerReaderMappings[writeIdx] = m_writerReaderMappings[readIdx];
      }
      ++writeIdx;
    }
  }
  m_numWriterReaderMappings = writeIdx;
}

void Participant::removeWriterToReaderMappings(const GuidPrefix_t &guidPrefix) {
  removeWriterToReaderMappingsIf(
      [&](const Guid_t &writerGuid) { return writerGuid.prefix == guidPrefix; });
}

void Participant::removeWriterToReaderMapping(const Guid_t &writerGuid) {
  removeWriterToReaderMappingsIf(
      [&](const Guid_t &mapped) { return mapped == writerGuid; });
}

rtps::Reader *
Participant::lookupReaderByWriterGuid(const Guid_t &writerGuid) const {
  Lock lock{m_mappingMutex};
  for (uint8_t i = 0; i < m_numWriterReaderMappings; ++i) {
    if (m_writerReaderMappings[i].writerGuid == writerGuid) {
      return m_writerReaderMappings[i].reader;
    }
  }
  return nullptr;
}

rtps::Writer *
Participant::getMatchingWriter(const TopicData &readerTopicData) const {
  for (uint8_t i = 0; i < m_numWriters; ++i) {
    if (m_writers[i]->m_attributes.matchesTopicOf(readerTopicData) &&
        (readerTopicData.reliabilityKind == ReliabilityKind_t::BEST_EFFORT ||
         m_writers[i]->m_attributes.reliabilityKind ==
             ReliabilityKind_t::RELIABLE)) {
      return m_writers[i];
    }
  }
  return nullptr;
}

rtps::Reader *
Participant::getMatchingReader(const TopicData &writerTopicData) const {
  for (uint8_t i = 0; i < m_numReaders; ++i) {
    if (m_readers[i]->m_attributes.matchesTopicOf(writerTopicData) &&
        (writerTopicData.reliabilityKind == ReliabilityKind_t::RELIABLE ||
         m_readers[i]->m_attributes.reliabilityKind ==
             ReliabilityKind_t::BEST_EFFORT)) {
      return m_readers[i];
    }
  }
  return nullptr;
}

rtps::Writer *Participant::getMatchingWriter(
    const TopicDataCompressed &readerTopicData) const {
  for (uint8_t i = 0; i < m_numWriters; ++i) {
    if (readerTopicData.matchesTopicOf(m_writers[i]->m_attributes) &&
        (readerTopicData.reliabilityKind == ReliabilityKind_t::BEST_EFFORT ||
         m_writers[i]->m_attributes.reliabilityKind ==
             ReliabilityKind_t::RELIABLE)) {
      return m_writers[i];
    }
  }
  return nullptr;
}

rtps::Reader *Participant::getMatchingReader(
    const TopicDataCompressed &writerTopicData) const {
  for (uint8_t i = 0; i < m_numReaders; ++i) {
    if (writerTopicData.matchesTopicOf(m_readers[i]->m_attributes) &&
        (writerTopicData.reliabilityKind == ReliabilityKind_t::RELIABLE ||
         m_readers[i]->m_attributes.reliabilityKind ==
             ReliabilityKind_t::BEST_EFFORT)) {
      return m_readers[i];
    }
  }
  return nullptr;
}

bool Participant::addNewRemoteParticipant(
    const ParticipantProxyData &remotePart) {
  Lock lock{m_mutex};
  return m_remoteParticipants.add(remotePart);
}

bool Participant::removeRemoteParticipant(const GuidPrefix_t &prefix) {
  return removeRemoteParticipant(prefix, false);
}

bool Participant::removeRemoteParticipant(const GuidPrefix_t &prefix,
                                          bool onlyIfExpired) {
  // The SEDP lock is held for the whole removal, so no announcement can
  // install a proxy of this participant between the check and the cleanup.
  // The expiry path also holds the SPDP lock (see SPDPAgent::runBroadcast),
  // so the participant cannot be rediscovered meanwhile. Its lease can still
  // be refreshed by a HEARTBEAT or a ParticipantMessage, which take only
  // m_mutex: takeRemoteParticipant() therefore rechecks the lease under
  // m_mutex before removing.
  return m_sedpAgent.runExclusive([&]() {
    if (!takeRemoteParticipant(prefix, onlyIfExpired)) {
      return false;
    }
    m_sedpAgent.removeUnmatchedEntitiesOfParticipantLocked(prefix);
    removeAllEntitiesOfParticipant(prefix);
    return true;
  });
}

bool Participant::takeRemoteParticipant(const GuidPrefix_t &prefix,
                                        bool onlyIfExpired) {
  auto isElementToRemove = [&](const ParticipantProxyData &proxy) {
    return proxy.m_guid.prefix == prefix;
  };
  auto thunk = [](void *arg, const ParticipantProxyData &value) {
    return (*static_cast<decltype(isElementToRemove) *>(arg))(value);
  };
  Lock lock{m_mutex};
  if (onlyIfExpired) {
    // Recheck under the lock: a HEARTBEAT or ParticipantMessage may have
    // refreshed the lease after the expiry scan.
    for (auto &remote : m_remoteParticipants) {
      if (remote.m_guid.prefix == prefix && remote.isAlive()) {
        return false;
      }
    }
  }
  return m_remoteParticipants.remove(thunk, &isElementToRemove);
}

void Participant::removeAllEntitiesOfParticipant(const GuidPrefix_t &prefix) {
  for (auto i = 0; i < m_numWriters; i++) {
    m_writers[i]->removeReaderOfParticipant(prefix);
  }

  for (auto i = 0; i < m_numReaders; i++) {
    m_readers[i]->removeWriterOfParticipant(prefix);
  }

  removeWriterToReaderMappings(prefix);
}

void Participant::removeRemoteWriter(const Guid_t &writerGuid) {
  for (auto i = 0; i < m_numReaders; i++) {
    m_readers[i]->removeWriter(writerGuid);
  }
  removeWriterToReaderMapping(writerGuid);
}

void Participant::removeRemoteReader(const Guid_t &readerGuid) {
  for (auto i = 0; i < m_numWriters; i++) {
    m_writers[i]->removeReader(readerGuid);
  }
}

void Participant::tryMatchDiscoveredEndpoints() {
  m_sedpAgent.tryMatchUnmatchedEndpoints();
}

const rtps::ParticipantProxyData *
Participant::findRemoteParticipant(const GuidPrefix_t &prefix) {
  auto isElementToFind = [&](const ParticipantProxyData &proxy) {
    return proxy.m_guid.prefix == prefix;
  };
  auto thunk = [](void *arg, const ParticipantProxyData &value) {
    return (*static_cast<decltype(isElementToFind) *>(arg))(value);
  };
  Lock lock{m_mutex};
  return m_remoteParticipants.find(thunk, &isElementToFind);
}

void Participant::assertRemoteLiveliness(const GuidPrefix_t &prefix,
                                         uint32_t participantMessageKind) {
  uint32_t livelinessKind = 0;
  if (prefix == m_guidPrefix ||
      !livelinessKindAssertedBy(participantMessageKind, livelinessKind)) {
    return;
  }
  forEachReader([&](Reader &reader) {
    reader.assertWriterLivelinessOfParticipant(prefix, livelinessKind);
  });
}

void Participant::refreshRemoteParticipantLiveliness(
    const GuidPrefix_t &prefix) {
  auto isElementToFind = [&](const ParticipantProxyData &proxy) {
    return proxy.m_guid.prefix == prefix;
  };
  auto thunk = [](void *arg, const ParticipantProxyData &value) {
    return (*static_cast<decltype(isElementToFind) *>(arg))(value);
  };
  Lock lock{m_mutex};
  auto remoteParticipant = m_remoteParticipants.find(thunk, &isElementToFind);
  if (remoteParticipant != nullptr) {
    remoteParticipant->onAliveSignal();
  }
}

bool Participant::hasReaderWithMulticastLocator(ip4_addr_t address) {
  for (uint8_t i = 0; i < m_numReaders; i++) {
    if (m_readers[i]->m_attributes.multicastLocator.isSameAddress(&address)) {
      return true;
    }
  }
  return false;
}

uint32_t Participant::getRemoteParticipantCount() {
  Lock lock{m_mutex};
  return m_remoteParticipants.getNumElements();
}

rtps::MessageReceiver *Participant::getMessageReceiver() { return &m_receiver; }

void Participant::addHeartbeat(GuidPrefix_t sourceGuidPrefix) {
  Lock lock{m_mutex};
  for (auto &remote : m_remoteParticipants) {
    if (remote.m_guid.prefix == sourceGuidPrefix) {
      remote.onAliveSignal();
      break;
    }
  }
}

bool Participant::checkAndResetHeartbeats() {
  // Called with the SPDP lock held. Collect candidates under m_mutex, then
  // remove each one that is still expired: removal takes the SEDP lock, which
  // must come before m_mutex, and must not remove from the pool while it is
  // being iterated.
  std::array<GuidPrefix_t, Config::SPDP_MAX_NUMBER_FOUND_PARTICIPANTS>
      expired{};
  uint32_t numExpired = 0;
  {
    Lock lock{m_mutex};
    PARTICIPANT_LOG("Have %u remote participants\n",
                    (unsigned int)m_remoteParticipants.getNumElements());
    for (auto &remote : m_remoteParticipants) {
      PARTICIPANT_LOG("remote participant age = %u\n",
                      (unsigned int)remote.getAliveSignalAgeInMilliseconds());
      if (remote.isAlive()) {
        continue;
      }
      if (numExpired < expired.size()) {
        expired[numExpired++] = remote.m_guid.prefix;
      }
    }
  }
  for (uint32_t i = 0; i < numExpired; ++i) {
    if (removeRemoteParticipant(expired[i], true)) {
      PARTICIPANT_LOG("removed expired remote participant\n");
    }
  }
  return true;
}

rtps::SPDPAgent &Participant::getSPDPAgent() { return m_spdpAgent; }

bool Participant::addBuiltInEndpoints(BuiltInEndpoints &endpoints) {
  // SPDP, SEDP publications, SEDP subscriptions and ParticipantMessage: with
  // room for these four of each kind the registrations below cannot fail.
  static_assert(Config::NUM_WRITERS_PER_PARTICIPANT >= 4 &&
                    Config::NUM_READERS_PER_PARTICIPANT >= 4,
                "a participant needs room for its built-in endpoints");
  // SEDP first: SPDP may already send an announcement in init().
  if (!m_sedpAgent.init(*this, endpoints) ||
      !m_spdpAgent.init(*this, endpoints)) {
    return false;
  }
  m_hasBuilInEndpoints = true;

  // This needs to be done after initializing the agents
  addWriter(endpoints.spdpWriter);
  addReader(endpoints.spdpReader);
  addWriter(endpoints.sedpPubWriter);
  addReader(endpoints.sedpPubReader);
  addWriter(endpoints.sedpSubWriter);
  addReader(endpoints.sedpSubReader);
  if (endpoints.participantMessageWriter != nullptr &&
      endpoints.participantMessageReader != nullptr) {
    m_participantMessageWriter = endpoints.participantMessageWriter;
    endpoints.participantMessageReader->registerCallback(
        receiveParticipantMessage, this);
    addWriter(endpoints.participantMessageWriter);
    addReader(endpoints.participantMessageReader);
  }
  return true;
}

void Participant::receiveParticipantMessage(void *callee,
                                            const ReaderCacheChange &change) {
  // Disposals and unregistrations carry no assertion.
  if (callee == nullptr || change.kind != ChangeKind_t::ALIVE) {
    return;
  }
  GuidPrefix_t assertedPrefix;
  uint32_t kind = 0;
  // A participant may only assert its own liveliness.
  if (!parseParticipantMessage(change.getData(), change.getDataSize(),
                               assertedPrefix, kind) ||
      !(assertedPrefix == change.writerGuid.prefix)) {
    return;
  }
  static_cast<Participant *>(callee)->assertRemoteLiveliness(assertedPrefix,
                                                            kind);
}

bool Participant::assertLiveliness(uint32_t participantMessageKind) {
  if (m_participantMessageWriter == nullptr) {
    return false;
  }
  std::array<uint8_t, PARTICIPANT_MESSAGE_SIZE> message{};
  if (!serializeParticipantMessage(m_guidPrefix, participantMessageKind,
                                   message.data(), message.size())) {
    return false;
  }
  // Keep Last 1: the new assertion replaces the previous one in the history
  // and is repaired like any Reliable sample until acknowledged.
  if (m_participantMessageWriter->newChange(
          ChangeKind_t::ALIVE, message.data(),
          static_cast<DataSize_t>(message.size())) == nullptr) {
    return false;
  }
  // A Reliable Reader delivers in order. If the previous assertion was lost,
  // it would hold this one back until the next periodic HEARTBEAT (seconds)
  // told it that the lost one is gone, and the lease could run out meanwhile.
  // A HEARTBEAT sent right after this DATA announces the new range, so the
  // Reader skips the lost assertion and delivers this one as soon as it
  // arrives.
  m_participantMessageWriter->sendHeartbeatAfterNextData();
  return true;
}

void Participant::newMessage(const uint8_t *data, DataSize_t size) {
  m_receiver.processMessage(data, size);
}
