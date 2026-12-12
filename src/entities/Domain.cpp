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

#include "rtps/entities/Domain.h"
#include "rtps/entities/EndpointQosValidation.h"
#include "rtps/entities/LivelinessState.h"
#include "rtps/entities/QosTime.h"
#include "rtps/messages/MessageFactory.h"
#include "rtps/messages/ParticipantMessage.h"
#include "rtps/utils/Log.h"
#include "rtps/utils/ThreadUtils.h"

#include <new>
#include "rtps/utils/udpUtils.h"
#ifdef ESP_PLATFORM
#include "esp_random.h"
#endif

#if DOMAIN_VERBOSE && RTPS_GLOBAL_VERBOSE
#define DOMAIN_LOG(...)                                                        \
  if (true) {                                                                  \
    printf("[Domain] ");                                                       \
    printf(__VA_ARGS__);                                                       \
    printf("\n");                                                              \
  }
#else
#define DOMAIN_LOG(...) //
#endif

using rtps::Domain;

namespace {
// An endpoint was initialized but could not be added to its participant (for
// example because its SEDP announcement failed). Release what init() took
// and return the slot to its never-used state, so the next creation can
// initialize it again without leaking a task or mutexes.
template <class Endpoint> void discardEndpoint(Endpoint &endpoint) {
  endpoint.releaseResources();
  endpoint.~Endpoint();
  new (&endpoint) Endpoint();
}

// Discard the endpoints in [first, count) and shrink count back to first.
template <class Pool, class Count>
void discardEndpoints(Pool &pool, Count first, Count &count) {
  while (count > first) {
    --count;
    discardEndpoint(pool[count]);
  }
}
} // namespace

Domain::Domain()
    : m_threadPool(receiveJumppad, this),
      m_transport(ThreadPool::readCallback, &m_threadPool) {
  m_transport.createUdpConnection(getUserMulticastPort());
  m_transport.createUdpConnection(getBuiltInMulticastPort());
  m_transport.joinMultiCastGroup(transformIP4ToU32(239, 255, 0, 1));
}

Domain::~Domain() { stop(); }

bool Domain::completeInit() {
  if (m_initComplete) {
    return true;
  }
  // The Domain counts as initialized only when every task it needs runs. A
  // failed attempt stops the tasks it started, so it leaves nothing running
  // and may be repeated.
  if (!m_threadPool.startThreads()) {
    // startThreads() has already stopped the workers it started.
    DOMAIN_LOG("Failed starting threads\n");
    return false;
  }
  // Without its SPDP task a participant is never discovered.
  for (auto i = 0; i < m_nextParticipantId; i++) {
    if (!m_participants[i].getSPDPAgent().start()) {
      DOMAIN_LOG("Failed starting SPDP\n");
      stopStartedTasks();
      return false;
    }
  }
  if (!startQosMonitor()) {
    DOMAIN_LOG("Failed starting the QoS monitor\n");
    stopStartedTasks();
    return false;
  }
  m_initComplete = true;
  return true;
}

bool Domain::startQosMonitor() {
  if (m_qosMonitorRunning.exchange(true)) {
    return true;
  }
  m_qosMonitorActive.store(true, std::memory_order_release);
  m_qosMonitorThread = sys_thread_new(
      "QoSMonitor", qosMonitorJumppad, this, Config::HEARTBEAT_STACKSIZE,
      Config::THREAD_POOL_READER_PRIO);
  if (!threadCreated(m_qosMonitorThread)) {
    // No task will ever clear the flags, so stop() must not wait for one.
    m_qosMonitorActive.store(false, std::memory_order_release);
    m_qosMonitorRunning.store(false);
    return false;
  }
  return true;
}

void Domain::stopStartedTasks() {
  // SPDP first: its task hands announcements to the writer threads.
  for (auto i = 0; i < m_nextParticipantId; i++) {
    m_participants[i].getSPDPAgent().stop();
  }
  if (m_qosMonitorRunning.exchange(false)) {
    // The monitor may be sleeping, waiting for an endpoint mutex or running an
    // application callback. Wait until it has left the loop before the caller
    // (for example ~Domain) destroys the endpoints it visits.
    waitForThreadExit(m_qosMonitorActive);
  }
  m_threadPool.stopThreads();
}

void Domain::stop() {
  stopStartedTasks();
  // completeInit() may start the tasks again.
  m_initComplete = false;
}

void Domain::publishMonitoredEndpoints() {
  m_monitoredStatefulWriters.store(m_numStatefulWriters,
                                   std::memory_order_release);
  m_monitoredStatefulReaders.store(m_numStatefulReaders,
                                   std::memory_order_release);
}

void Domain::receiveJumppad(void *callee, const PacketInfo &packet) {
  auto domain = static_cast<Domain *>(callee);
  domain->receiveCallback(packet);
}

void Domain::qosMonitorJumppad(void *callee) {
  static_cast<Domain *>(callee)->qosMonitorLoop();
}

void Domain::qosMonitorLoop() {
  while (m_qosMonitorRunning.load()) {
    const uint8_t numWriters =
        m_monitoredStatefulWriters.load(std::memory_order_acquire);
    const uint8_t numReaders =
        m_monitoredStatefulReaders.load(std::memory_order_acquire);
    for (uint8_t i = 0; i < numWriters; ++i) {
      m_statefulWriters[i].checkDeadlineMissed();
      m_statefulWriters[i].assertLivelinessOnWireIfDue();
    }
    assertParticipantLivelinessIfDue();
    for (uint8_t i = 0; i < numReaders; ++i) {
      m_statefulReaders[i].checkDeadlineMissed();
      m_statefulReaders[i].checkReliabilityRepair();
      m_statefulReaders[i].checkLiveliness();
    }
#ifdef ESP_PLATFORM
    sys_msleep(Config::QOS_MONITOR_EFFECTIVE_PERIOD_MS);
#else
    sys_msleep(Config::QOS_MONITOR_PERIOD_MS);
#endif
  }
  m_qosMonitorActive.store(false, std::memory_order_release);
  // Nothing of this Domain may be touched after the flag is cleared: stop()
  // returns and the Domain can be destroyed.
  exitCurrentThread();
}

void Domain::noteWriterLivelinessLease(uint32_t leaseMs) {
  if (leaseMs == 0) {
    return;
  }
  uint32_t current = m_minWriterLivelinessLeaseMs.load();
  while ((current == 0 || leaseMs < current) &&
         !m_minWriterLivelinessLeaseMs.compare_exchange_weak(current,
                                                             leaseMs)) {
  }
}

void Domain::assertParticipantLivelinessIfDue() {
  const uint32_t leaseMs = m_minWriterLivelinessLeaseMs.load();
  const uint32_t nowMs = rtps::getCurrentTimeMs();
  if (!livelinessAssertionDue(m_hasAssertedParticipantLiveliness,
                              m_lastParticipantLivelinessMs, leaseMs, nowMs)) {
    return;
  }
  m_hasAssertedParticipantLiveliness = true;
  m_lastParticipantLivelinessMs = nowMs;
  for (ParticipantId_t id = PARTICIPANT_START_ID; id < m_nextParticipantId;
       ++id) {
    m_participants[id - PARTICIPANT_START_ID].assertLiveliness(
        PARTICIPANT_MESSAGE_KIND_AUTOMATIC);
  }
}

bool Domain::hasRoomForBuiltinEndpoints() const {
  // Per participant: SPDP writer and reader (Best Effort); SEDP publications,
  // SEDP subscriptions and ParticipantMessage writers and readers (Reliable).
  constexpr size_t statelessPerParticipant = 1;
  constexpr size_t statefulPerParticipant = 3;
  return m_numStatelessWriters + statelessPerParticipant <=
             m_statelessWriters.size() &&
         m_numStatelessReaders + statelessPerParticipant <=
             m_statelessReaders.size() &&
         m_numStatefulWriters + statefulPerParticipant <=
             m_statefulWriters.size() &&
         m_numStatefulReaders + statefulPerParticipant <=
             m_statefulReaders.size();
}

void Domain::receiveCallback(const PacketInfo &packet) {
  if (packet.buffer.firstElement->next != nullptr) {

    DOMAIN_LOG("Cannot handle multiple elements chained. You might "
               "want to increase PBUF_POOL_BUFSIZE\n");
  }

  if (isMetaMultiCastPort(packet.destPort)) {
    // Pass to all
    DOMAIN_LOG("Domain: Multicast to port %u\n", packet.destPort);
    for (auto i = 0; i < m_nextParticipantId - PARTICIPANT_START_ID; ++i) {
      m_participants[i].newMessage(
          static_cast<uint8_t *>(packet.buffer.firstElement->payload),
          packet.buffer.firstElement->len);
    }
    // First Check if UserTraffic Multicast
  } else if (isUserMultiCastPort(packet.destPort)) {
    // Pass to Participant with assigned Multicast Adress (Port ist everytime
    // the same)
    DOMAIN_LOG("Domain: Got user multicast message on port %u\n",
               packet.destPort);
    for (auto i = 0; i < m_nextParticipantId - PARTICIPANT_START_ID; ++i) {
      if (m_participants[i].hasReaderWithMulticastLocator(packet.destAddr)) {
        DOMAIN_LOG("Domain: Forward Multicast only to Participant: %u\n", i);
        m_participants[i].newMessage(
            static_cast<uint8_t *>(packet.buffer.firstElement->payload),
            packet.buffer.firstElement->len);
      }
    }
  } else {
    // Pass to addressed one only (Unicast, by Port)
    ParticipantId_t id = getParticipantIdFromUnicastPort(
        packet.destPort, isUserPort(packet.destPort));
    if (id != PARTICIPANT_ID_INVALID) {
      DOMAIN_LOG("Domain: Got unicast message on port %u\n", packet.destPort);
      if (id < m_nextParticipantId &&
          id >= PARTICIPANT_START_ID) { // added extra check to avoid segfault
                                        // (id below START_ID)
        m_participants[id - PARTICIPANT_START_ID].newMessage(
            static_cast<uint8_t *>(packet.buffer.firstElement->payload),
            packet.buffer.firstElement->len);
      } else {
        DOMAIN_LOG("Domain: Participant id too high or unplausible.\n");
      }
    } else {
      DOMAIN_LOG("Domain: Got message to port %u: no matching participant\n",
                 packet.destPort);
    }
  }
}

rtps::Participant *Domain::createParticipant() {

  DOMAIN_LOG("Domain: Creating new participant.\n");

  auto nextSlot =
      static_cast<uint8_t>(m_nextParticipantId - PARTICIPANT_START_ID);
  if (m_initComplete || m_participants.size() <= nextSlot) {
    return nullptr;
  }

  if (!hasRoomForBuiltinEndpoints()) {
    DOMAIN_LOG("Domain: no endpoint slots left for the built-in endpoints\n");
    return nullptr;
  }

  auto &entry = m_participants[nextSlot];
  entry.reuse(generateGuidPrefix(m_nextParticipantId), m_nextParticipantId);
  registerPort(entry);
  if (!createBuiltinWritersAndReaders(entry)) {
    DOMAIN_LOG("Domain: failed to create the built-in endpoints\n");
    return nullptr;
  }
  ++m_nextParticipantId;
  return &entry;
}

bool Domain::createBuiltinWritersAndReaders(Participant &part) {
  const auto firstStatelessWriter = m_numStatelessWriters;
  const auto firstStatelessReader = m_numStatelessReaders;
  const auto firstStatefulWriter = m_numStatefulWriters;
  const auto firstStatefulReader = m_numStatefulReaders;
  // A task or mutex could not be created. Release what was created and give
  // the slots back, so no thread or monitor ever uses a half-built endpoint.
  auto rollback = [&]() {
    discardEndpoints(m_statelessWriters, firstStatelessWriter,
                     m_numStatelessWriters);
    discardEndpoints(m_statelessReaders, firstStatelessReader,
                     m_numStatelessReaders);
    discardEndpoints(m_statefulWriters, firstStatefulWriter,
                     m_numStatefulWriters);
    discardEndpoints(m_statefulReaders, firstStatefulReader,
                     m_numStatefulReaders);
    return false;
  };

  // SPDP
  StatelessWriter &spdpWriter = m_statelessWriters[m_numStatelessWriters++];
  StatelessReader &spdpReader = m_statelessReaders[m_numStatelessReaders++];

  TopicData spdpWriterAttributes;
  spdpWriterAttributes.topicName[0] = '\0';
  spdpWriterAttributes.typeName[0] = '\0';
  spdpWriterAttributes.reliabilityKind = ReliabilityKind_t::BEST_EFFORT;
  spdpWriterAttributes.durabilityKind = DurabilityKind_t::TRANSIENT_LOCAL;
  spdpWriterAttributes.endpointGuid.prefix = part.m_guidPrefix;
  spdpWriterAttributes.endpointGuid.entityId =
      ENTITYID_SPDP_BUILTIN_PARTICIPANT_WRITER;
  spdpWriterAttributes.unicastLocator = getBuiltInMulticastLocator();

  spdpWriter.init(spdpWriterAttributes, TopicKind_t::WITH_KEY, &m_threadPool,
                  m_transport);
  if (!spdpWriter.isInitialized()) {
    return rollback();
  }
  spdpWriter.addNewMatchedReader(
      ReaderProxy{{part.m_guidPrefix, ENTITYID_SPDP_BUILTIN_PARTICIPANT_READER},
                  getBuiltInMulticastLocator()});

  TopicData spdpReaderAttributes;
  spdpReaderAttributes.endpointGuid = {
      part.m_guidPrefix, ENTITYID_SPDP_BUILTIN_PARTICIPANT_READER};
  spdpReader.init(spdpReaderAttributes);

  // SEDP
  StatefulReader &sedpPubReader = m_statefulReaders[m_numStatefulReaders++];
  StatefulReader &sedpSubReader = m_statefulReaders[m_numStatefulReaders++];
  StatefulWriter &sedpPubWriter = m_statefulWriters[m_numStatefulWriters++];
  StatefulWriter &sedpSubWriter = m_statefulWriters[m_numStatefulWriters++];

  // Prepare attributes
  TopicData sedpAttributes;
  sedpAttributes.topicName[0] = '\0';
  sedpAttributes.typeName[0] = '\0';
  sedpAttributes.reliabilityKind = ReliabilityKind_t::RELIABLE;
  sedpAttributes.durabilityKind = DurabilityKind_t::TRANSIENT_LOCAL;
  sedpAttributes.endpointGuid.prefix = part.m_guidPrefix;
  sedpAttributes.unicastLocator =
      getBuiltInUnicastLocator(part.m_participantId);

  // READER
  sedpAttributes.endpointGuid.entityId =
      ENTITYID_SEDP_BUILTIN_PUBLICATIONS_READER;
  sedpPubReader.init(sedpAttributes, m_transport);
  sedpAttributes.endpointGuid.entityId =
      ENTITYID_SEDP_BUILTIN_SUBSCRIPTIONS_READER;
  sedpSubReader.init(sedpAttributes, m_transport);

  // WRITER
  sedpAttributes.endpointGuid.entityId =
      ENTITYID_SEDP_BUILTIN_PUBLICATIONS_WRITER;
  sedpPubWriter.init(sedpAttributes, TopicKind_t::NO_KEY, &m_threadPool,
                     m_transport);

  sedpAttributes.endpointGuid.entityId =
      ENTITYID_SEDP_BUILTIN_SUBSCRIPTIONS_WRITER;
  sedpSubWriter.init(sedpAttributes, TopicKind_t::NO_KEY, &m_threadPool,
                     m_transport);

  // ParticipantMessage, for liveliness assertions (DDSI-RTPS 8.4.13)
  StatefulReader &participantMessageReader =
      m_statefulReaders[m_numStatefulReaders++];
  StatefulWriter &participantMessageWriter =
      m_statefulWriters[m_numStatefulWriters++];
  sedpAttributes.endpointGuid.entityId =
      ENTITYID_P2P_BUILTIN_PARTICIPANT_MESSAGE_READER;
  participantMessageReader.init(sedpAttributes, m_transport);
  sedpAttributes.endpointGuid.entityId =
      ENTITYID_P2P_BUILTIN_PARTICIPANT_MESSAGE_WRITER;
  participantMessageWriter.init(sedpAttributes, TopicKind_t::WITH_KEY,
                                &m_threadPool, m_transport);
  if (!spdpReader.isInitialized() ||
      !sedpPubReader.isInitialized() || !sedpSubReader.isInitialized() ||
      !sedpPubWriter.isInitialized() || !sedpSubWriter.isInitialized() ||
      !participantMessageReader.isInitialized() ||
      !participantMessageWriter.isInitialized()) {
    return rollback();
  }

  // One instance per participant and kind, and only AUTOMATIC is sent: the
  // latest assertion supersedes the earlier ones.
  participantMessageWriter.setKeepAll(false);
  participantMessageWriter.setHistoryDepth(1);

  // COLLECT
  BuiltInEndpoints endpoints{};
  endpoints.spdpWriter = &spdpWriter;
  endpoints.spdpReader = &spdpReader;
  endpoints.sedpPubReader = &sedpPubReader;
  endpoints.sedpSubReader = &sedpSubReader;
  endpoints.sedpPubWriter = &sedpPubWriter;
  endpoints.sedpSubWriter = &sedpSubWriter;
  endpoints.participantMessageReader = &participantMessageReader;
  endpoints.participantMessageWriter = &participantMessageWriter;

  if (!part.addBuiltInEndpoints(endpoints)) {
    rollback();
    return false;
  }
  publishMonitoredEndpoints();
  return true;
}

void Domain::registerPort(const Participant &part) {
  m_transport.createUdpConnection(getUserUnicastPort(part.m_participantId));
  m_transport.createUdpConnection(getBuiltInUnicastPort(part.m_participantId));
}

void Domain::registerMulticastPort(FullLengthLocator mcastLocator) {
  if (mcastLocator.kind == LocatorKind_t::LOCATOR_KIND_UDPv4) {
    m_transport.createUdpConnection(mcastLocator.getLocatorPort());
  }
}

rtps::Reader *Domain::readerExists(Participant &part, const char *topicName,
                                   const char *typeName, bool reliable) {
  if (reliable) {
    for (unsigned int i = 0; i < m_numStatefulReaders; i++) {
      if (m_statefulReaders[i].isInitialized()) {
        if (strncmp(m_statefulReaders[i].m_attributes.topicName, topicName,
                    Config::MAX_TYPENAME_LENGTH) != 0) {
          continue;
        }

        if (strncmp(m_statefulReaders[i].m_attributes.typeName, typeName,
                    Config::MAX_TYPENAME_LENGTH) != 0) {
          continue;
        }

        DOMAIN_LOG("StatefulReader exists already [%s, %s]\n", topicName,
                   typeName);

        return &m_statefulReaders[i];
      }
    }
  } else {
    for (unsigned int i = 0; i < m_numStatelessReaders; i++) {
      if (m_statelessReaders[i].isInitialized()) {
        if (strncmp(m_statelessReaders[i].m_attributes.topicName, topicName,
                    Config::MAX_TYPENAME_LENGTH) != 0) {
          continue;
        }

        if (strncmp(m_statelessReaders[i].m_attributes.typeName, typeName,
                    Config::MAX_TYPENAME_LENGTH) != 0) {
          continue;
        }

        DOMAIN_LOG("StatelessReader exists [%s, %s]\n", topicName, typeName);

        return &m_statelessReaders[i];
      }
    }
  }

  return nullptr;
}

rtps::Writer *Domain::writerExists(Participant &part, const char *topicName,
                                   const char *typeName, bool reliable) {
  if (reliable) {
    for (unsigned int i = 0; i < m_numStatefulWriters; i++) {
      if (m_statefulWriters[i].isInitialized()) {
        if (strncmp(m_statefulWriters[i].m_attributes.topicName, topicName,
                    Config::MAX_TYPENAME_LENGTH) != 0) {
          continue;
        }

        if (strncmp(m_statefulWriters[i].m_attributes.typeName, typeName,
                    Config::MAX_TYPENAME_LENGTH) != 0) {
          continue;
        }

        DOMAIN_LOG("StatefulWriter exists [%s, %s]\n", topicName, typeName);

        return &m_statefulWriters[i];
      }
    }
  } else {
    for (unsigned int i = 0; i < m_numStatelessWriters; i++) {
      if (m_statelessWriters[i].isInitialized()) {
        if (strncmp(m_statelessWriters[i].m_attributes.topicName, topicName,
                    Config::MAX_TYPENAME_LENGTH) != 0) {
          continue;
        }

        if (strncmp(m_statelessWriters[i].m_attributes.typeName, typeName,
                    Config::MAX_TYPENAME_LENGTH) != 0) {
          continue;
        }

        DOMAIN_LOG("StatelessWriter exists [%s, %s]\n", topicName, typeName);

        return &m_statelessWriters[i];
      }
    }
  }

  return nullptr;
}

rtps::Writer *Domain::createWriter(Participant &part, const char *topicName,
                                   const char *typeName, bool reliable,
                                   ReliabilityKind_t reliabilityKind,
                                   DurabilityKind_t durabilityKind,
                                   bool enforceUnicast,
                                   uint32_t deadlineMs, uint32_t lifespanMs,
                                   uint32_t livelinessLeaseMs,
                                   uint32_t historyKind, uint32_t historyDepth,
                                   uint32_t maxSamples, uint32_t maxBytes) {
  const uint32_t physicalCapacity =
      reliable ? Config::HISTORY_SIZE_STATEFUL
               : Config::HISTORY_SIZE_STATELESS;
  const uint32_t effectiveHistoryDepth =
      normalizedHistoryDepth(historyKind, historyDepth);
  if (!embeddedWriterQosSupported(
          reliable, reliabilityKind, durabilityKind, historyKind,
          historyDepth, physicalCapacity, maxSamples, deadlineMs,
          lifespanMs, livelinessLeaseMs)) {
    DOMAIN_LOG("Invalid or unsupported Writer QoS.\n");
    return nullptr;
  }

  // Check if there is enough capacity for more writers
  if ((reliable && m_statefulWriters.size() <= m_numStatefulWriters) ||
      (!reliable && m_statelessWriters.size() <= m_numStatelessWriters) ||
      part.isWritersFull()) {

    DOMAIN_LOG("No Writer created. Max Number of Writers reached.\n");

    return nullptr;
  }

  // TODO Distinguish WithKey and NoKey (Also changes EntityKind)
  TopicData attributes;

  // Bounds check: >= because we need space for null terminator
  if (strlen(topicName) >= Config::MAX_TOPICNAME_LENGTH ||
      strlen(typeName) >= Config::MAX_TYPENAME_LENGTH) {
    return nullptr;
  }
  // Use strncpy with explicit null termination for safety
  strncpy(attributes.topicName, topicName, Config::MAX_TOPICNAME_LENGTH - 1);
  attributes.topicName[Config::MAX_TOPICNAME_LENGTH - 1] = '\0';
  strncpy(attributes.typeName, typeName, Config::MAX_TYPENAME_LENGTH - 1);
  attributes.typeName[Config::MAX_TYPENAME_LENGTH - 1] = '\0';
  attributes.endpointGuid.prefix = part.m_guidPrefix;
  attributes.endpointGuid.entityId = {
      part.getNextUserEntityKey(),
      EntityKind_t::USER_DEFINED_WRITER_WITHOUT_KEY};
  attributes.unicastLocator = getUserUnicastLocator(part.m_participantId);

  attributes.reliabilityKind = reliabilityKind;
  attributes.durabilityKind = durabilityKind;
  attributes.historyKind = historyKind;
  attributes.historyDepth = effectiveHistoryDepth;
  if (deadlineMs > 0) {
    attributes.deadlineSec = deadlineMs / 1000;
    attributes.deadlineFraction = rtpsFractionFromMilliseconds(deadlineMs);
  }
  if (lifespanMs > 0) {
    attributes.lifespanSec = lifespanMs / 1000;
    attributes.lifespanFraction = rtpsFractionFromMilliseconds(lifespanMs);
  }
  if (livelinessLeaseMs > 0) {
    attributes.livelinessSec = livelinessLeaseMs / 1000;
    attributes.livelinessFraction =
        rtpsFractionFromMilliseconds(livelinessLeaseMs);
  }
  attributes.maxSamples = maxSamples;
  attributes.maxBytes = maxBytes;

  DOMAIN_LOG("Creating writer[%s, %s] with Reliability=%d, Durability=%d\n",
             topicName, typeName, (int)reliabilityKind, (int)durabilityKind);

  if (reliable) {
    StatefulWriter &writer = m_statefulWriters[m_numStatefulWriters];
    writer.init(attributes, TopicKind_t::NO_KEY, &m_threadPool, m_transport,
                enforceUnicast);
    if (!writer.isInitialized()) {
      return nullptr;
    }
    writer.setDeadlineMs(deadlineMs);
    writer.setLifespanMs(lifespanMs);
    writer.setLivelinessLeaseMs(livelinessLeaseMs);
    writer.setResourceLimits(maxSamples, maxBytes);
    writer.setKeepAll(historyKind == HISTORY_KIND_KEEP_ALL);
    writer.setHistoryDepth(
        historyKind == HISTORY_KIND_KEEP_LAST ? effectiveHistoryDepth : 0);
    if (!part.addWriter(&writer)) {
      discardEndpoint(writer);
      return nullptr;
    }
    ++m_numStatefulWriters;
    noteWriterLivelinessLease(livelinessLeaseMs);
    publishMonitoredEndpoints();
    return &writer;
  } else {
    StatelessWriter &writer = m_statelessWriters[m_numStatelessWriters];
    writer.init(attributes, TopicKind_t::NO_KEY, &m_threadPool, m_transport,
                enforceUnicast);
    if (!writer.isInitialized()) {
      return nullptr;
    }
    writer.setResourceLimits(maxSamples, maxBytes);
    writer.setKeepAll(historyKind == HISTORY_KIND_KEEP_ALL);
    writer.setHistoryDepth(
        historyKind == HISTORY_KIND_KEEP_LAST ? effectiveHistoryDepth : 0);
    if (!part.addWriter(&writer)) {
      discardEndpoint(writer);
      return nullptr;
    }
    ++m_numStatelessWriters;
    noteWriterLivelinessLease(livelinessLeaseMs);
    return &writer;
  }
}

rtps::Reader *Domain::createReader(Participant &part, const char *topicName,
                                   const char *typeName, bool reliable,
                                   ReliabilityKind_t reliabilityKind,
                                   DurabilityKind_t durabilityKind,
                                   ip4_addr_t mcastaddress,
                                   uint32_t deadlineMs, uint32_t lifespanMs,
                                   uint32_t livelinessLeaseMs,
                                   uint32_t historyKind, uint32_t historyDepth,
                                   ddsReaderCallback_fp callback,
                                   void *callbackCallee,
                                   ddsReaderPayloadValidator_fp payloadValidator,
                                   void *payloadValidatorCallee) {
  const uint32_t effectiveHistoryDepth =
      normalizedHistoryDepth(historyKind, historyDepth);
  if (!embeddedReaderQosSupported(
          reliable, reliabilityKind, durabilityKind, historyKind,
          historyDepth, deadlineMs, lifespanMs, livelinessLeaseMs)) {
    DOMAIN_LOG("Invalid or unsupported Reader QoS.\n");
    return nullptr;
  }
  if ((reliable && m_statefulReaders.size() <= m_numStatefulReaders) ||
      (!reliable && m_statelessReaders.size() <= m_numStatelessReaders) ||
      part.isReadersFull()) {

    DOMAIN_LOG("No Reader created. Max Number of Readers reached.\n");

    return nullptr;
  }

  // TODO Distinguish WithKey and NoKey (Also changes EntityKind)
  TopicData attributes;

  // Bounds check: >= because we need space for null terminator
  if (strlen(topicName) >= Config::MAX_TOPICNAME_LENGTH ||
      strlen(typeName) >= Config::MAX_TYPENAME_LENGTH) {
    return nullptr;
  }
  // Use strncpy with explicit null termination for safety
  strncpy(attributes.topicName, topicName, Config::MAX_TOPICNAME_LENGTH - 1);
  attributes.topicName[Config::MAX_TOPICNAME_LENGTH - 1] = '\0';
  strncpy(attributes.typeName, typeName, Config::MAX_TYPENAME_LENGTH - 1);
  attributes.typeName[Config::MAX_TYPENAME_LENGTH - 1] = '\0';
  attributes.endpointGuid.prefix = part.m_guidPrefix;
  attributes.endpointGuid.entityId = {
      part.getNextUserEntityKey(),
      EntityKind_t::USER_DEFINED_READER_WITHOUT_KEY};
  attributes.unicastLocator = getUserUnicastLocator(part.m_participantId);
  if (!isZeroAddress(mcastaddress)) {
    if (ip4_addr_ismulticast(&mcastaddress)) {
      attributes.multicastLocator = rtps::FullLengthLocator::createUDPv4Locator(
          ip4_addr1(&mcastaddress), ip4_addr2(&mcastaddress),
          ip4_addr3(&mcastaddress), ip4_addr4(&mcastaddress),
          getUserMulticastPort());
      m_transport.joinMultiCastGroup(
          attributes.multicastLocator.getIp4Address());
      registerMulticastPort(attributes.multicastLocator);

      DOMAIN_LOG("Multicast enabled!\n");

    } else {

      DOMAIN_LOG("This is not a Multicastaddress!\n");
    }
  }

  // Use the provided QoS parameters instead of hard-coded defaults.
  attributes.reliabilityKind = reliabilityKind;
  attributes.durabilityKind = durabilityKind;
  attributes.historyKind = historyKind;
  attributes.historyDepth = effectiveHistoryDepth;
  if (deadlineMs > 0) {
    attributes.deadlineSec = deadlineMs / 1000;
    attributes.deadlineFraction = rtpsFractionFromMilliseconds(deadlineMs);
  }
  if (lifespanMs > 0) {
    attributes.lifespanSec = lifespanMs / 1000;
    attributes.lifespanFraction = rtpsFractionFromMilliseconds(lifespanMs);
  }
  if (livelinessLeaseMs > 0) {
    attributes.livelinessSec = livelinessLeaseMs / 1000;
    attributes.livelinessFraction =
        rtpsFractionFromMilliseconds(livelinessLeaseMs);
  }

  DOMAIN_LOG("Creating reader[%s, %s] with Reliability=%d, Durability=%d\n",
             topicName, typeName, (int)reliabilityKind, (int)durabilityKind);

  if (reliable) {
    if (m_numStatefulReaders == m_statefulReaders.size()) {
      return nullptr;
    }

    StatefulReader &reader = m_statefulReaders[m_numStatefulReaders];
    reader.init(attributes, m_transport);
    if (!reader.isInitialized()) {
      return nullptr;
    }
    reader.setDeadlineMs(deadlineMs);
    reader.setLivelinessLeaseMs(livelinessLeaseMs);
    if (callback != nullptr) {
      reader.registerCallback(callback, callbackCallee);
    }
    if (payloadValidator != nullptr) {
      reader.registerPayloadValidator(
          payloadValidator, payloadValidatorCallee);
    }

    if (!part.addReader(&reader)) {
      discardEndpoint(reader);
      return nullptr;
    }
    ++m_numStatefulReaders;
    publishMonitoredEndpoints();
    return &reader;
  } else {
    if (m_numStatelessReaders == m_statelessReaders.size()) {
      return nullptr;
    }

    StatelessReader &reader = m_statelessReaders[m_numStatelessReaders];
    reader.init(attributes);
    if (!reader.isInitialized()) {
      return nullptr;
    }
    if (callback != nullptr) {
      reader.registerCallback(callback, callbackCallee);
    }
    if (payloadValidator != nullptr) {
      reader.registerPayloadValidator(
          payloadValidator, payloadValidatorCallee);
    }

    if (!part.addReader(&reader)) {
      discardEndpoint(reader);
      return nullptr;
    }
    ++m_numStatelessReaders;
    return &reader;
  }
}

rtps::GuidPrefix_t Domain::generateGuidPrefix(ParticipantId_t id) const {
  GuidPrefix_t prefix = Config::BASE_GUID_PREFIX;
#if defined(ESP_PLATFORM)
  // Hardware RNG. srand(xTaskGetTickCount()) is not sufficient here: the boot
  // sequence is so deterministic that the tick seed repeats across boots, so a
  // rebooted node can draw the identical "random" prefix. A remote participant
  // that still holds reliable-stream state for that GUID (its SPDP lease has
  // not expired) then treats the reborn node's ACKNACKs as stale duplicates and
  // never re-serves SEDP data -> endpoint matching deadlocks until the lease
  // expires. Observed on hardware; see results/wireshark/RTPS_PARAMETER_EXPERIMENT.md.
  for (size_t i = 0; i < prefix.id.size(); i++) {
    prefix.id[i] = static_cast<uint8_t>(esp_random());
  }
#else
#if defined(unix) || defined(__unix__)
  srand(time(nullptr));
#else
  unsigned int seed = (int)xTaskGetTickCount();
  srand(seed);
#endif
  for (size_t i = 0; i < prefix.id.size(); i++) {
    prefix.id[i] = (rand() % 256);
  }
#endif
  prefix.id[prefix.id.size() - 1] = *reinterpret_cast<uint8_t *>(&id);
  return prefix;
}
