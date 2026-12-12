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

#include "rtps/discovery/SPDPAgent.h"
#include "lwip/sys.h"
#include "rtps/discovery/ParticipantProxyData.h"
#include "rtps/entities/Participant.h"
#include "rtps/entities/Reader.h"
#include "rtps/entities/Writer.h"
#include "rtps/entities/StatelessWriter.h"
#include "rtps/messages/MessageFactory.h"
#include "rtps/messages/MessageTypes.h"
#include "rtps/storages/PBufWrapper.h"
#include "rtps/utils/Log.h"
#include "rtps/utils/ThreadUtils.h"
#include "rtps/utils/udpUtils.h"

using rtps::SPDPAgent;
using rtps::SMElement::BuildInEndpointSet;
using rtps::SMElement::ParameterId;

SPDPAgent::~SPDPAgent() {
  stop();
  if (initialized) {
    sys_mutex_free(&m_mutex);
  }
  if (m_wakeSemValid) {
    sys_sem_free(&m_wakeSem);
  }
}

bool SPDPAgent::init(Participant &participant, BuiltInEndpoints &endpoints) {
  if (!m_wakeSemValid) {
    if (sys_sem_new(&m_wakeSem, 0) != ERR_OK) {
      SPDP_LOG("Could not alloc semaphore");
      return false;
    }
    m_wakeSemValid = true;
  }
  if (!initialized && sys_mutex_new(&m_mutex) != ERR_OK) {
    SPDP_LOG("Could not alloc mutex");
    return false;
  }
  mp_participant = &participant;
  m_buildInEndpoints = endpoints;
  m_buildInEndpoints.spdpReader->registerCallback(receiveCallback, this);

  ucdr_init_buffer(&m_microbuffer, m_outputBuffer.data(),
                   m_outputBuffer.size());
  // addInlineQos();
  addParticipantParameters();

#if RTPS_STATIC_PEER_DISCOVERY
  // Static-peer discovery (opt-in, see StaticPeerDiscovery.h): send the SPDP
  // announcement by unicast to the configured peer and register SEDP proxies
  // for it, for networks that drop UDP multicast.
  sendSpdpUnicast();
  SPDP_LOG("Unicast SPDP announcement sent to %d.%d.%d.%d:%d (%u bytes payload)",
           Config::REMOTE_PARTICIPANT_IP[0], Config::REMOTE_PARTICIPANT_IP[1],
           Config::REMOTE_PARTICIPANT_IP[2], Config::REMOTE_PARTICIPANT_IP[3],
           Config::REMOTE_SPDP_PORT,
           (unsigned int)ucdr_buffer_length(&m_microbuffer));
  registerSedpBuiltinEndpoints();
#endif

  initialized = true;
  return true;
}

bool SPDPAgent::start() {
  if (!initialized || m_running) {
    return m_running;
  }
  m_taskActive.store(true, std::memory_order_release);
  m_running = true;
  if (!threadCreated(sys_thread_new("SPDPThread", runBroadcast, this,
                                    Config::SPDP_WRITER_STACKSIZE,
                                    Config::SPDP_WRITER_PRIO))) {
    printf("[SPDP] failed to start the SPDP thread\n");
    // No task will ever clear the flags, so stop() must not wait for one.
    m_running = false;
    m_taskActive.store(false, std::memory_order_release);
    return false;
  }
  return true;
}

void SPDPAgent::stop() {
  if (!m_running.exchange(false)) {
    waitForThreadExit(m_taskActive);
    return;
  }
  sys_sem_signal(&m_wakeSem);
  // The task may be sending an announcement or checking leases: wait until it
  // has left its loop.
  waitForThreadExit(m_taskActive);
  // If the task's wait had already timed out, the signal is still pending and
  // would cut the first wait of a later start() short.
  while (sys_arch_sem_wait(&m_wakeSem, 1) != SYS_ARCH_TIMEOUT) {
  }
}

void SPDPAgent::runBroadcast(void *args) {
  SPDPAgent &agent = *static_cast<SPDPAgent *>(args);
  const DataSize_t size = ucdr_buffer_length(&agent.m_microbuffer);
  agent.m_buildInEndpoints.spdpWriter->newChange(
      ChangeKind_t::ALIVE, agent.m_microbuffer.init, size);
  while (true) {
    // Wait for the resend period, or less when stop() signals.
    sys_arch_sem_wait(&agent.m_wakeSem, Config::SPDP_RESEND_PERIOD_MS);
    if (!agent.m_running) {
      break;
    }
    agent.m_buildInEndpoints.spdpWriter->setAllChangesToUnsent();
#if RTPS_STATIC_PEER_DISCOVERY
    // Repeat the unicast announcement: if the first one was lost or the peer
    // started later, multicast cannot recover discovery on networks that
    // drop it.
    agent.sendSpdpUnicast();
#endif
    if (agent.m_cycleHB == Config::SPDP_CYCLECOUNT_HEARTBEAT) {
      agent.m_cycleHB = 0;
      // Under the SPDP lock: an announcement of an expiring participant is
      // processed either before its removal or after it.
      Lock lock{agent.m_mutex};
      agent.mp_participant->checkAndResetHeartbeats();
    } else {
      agent.m_cycleHB++;
    }
  }
  agent.m_taskActive.store(false, std::memory_order_release);
  // Nothing of the agent may be touched after the flag is cleared: stop()
  // returns and the endpoints can be destroyed.
  exitCurrentThread();
}

void SPDPAgent::receiveCallback(void *callee,
                                const ReaderCacheChange &cacheChange) {
  auto agent = static_cast<SPDPAgent *>(callee);
  agent->handleSPDPPackage(cacheChange);
}

void SPDPAgent::handleSPDPPackage(const ReaderCacheChange &cacheChange) {
  if (!initialized) {
    SPDP_LOG("Callback called without initialization\n");
    return;
  }

  // A participant that leaves is removed when its lease expires.
  if (cacheChange.kind != ChangeKind_t::ALIVE) {
    return;
  }

  Lock lock{m_mutex};
  if (cacheChange.size > m_inputBuffer.size()) {
    SPDP_LOG("Input buffer to small\n");
    return;
  }

  // Something went wrong deserializing remote participant
  if (!cacheChange.copyInto(m_inputBuffer.data(), m_inputBuffer.size())) {
    return;
  }

  ucdrBuffer buffer;
  ucdr_init_buffer(&buffer, m_inputBuffer.data(), m_inputBuffer.size());

  if (cacheChange.kind == ChangeKind_t::ALIVE) {
    configureEndianessAndOptions(buffer);
    volatile bool success =
        m_proxyDataBuffer.readFromUcdrBuffer(buffer, mp_participant);
    if (success) {
      // TODO In case we store the history we can free the history mutex here
      processProxyData();
    } else {
      SPDP_LOG("ParticipantProxyData deserializtaion failed\n");
    }
  } else {
    // TODO RemoveParticipant
  }
}

void SPDPAgent::configureEndianessAndOptions(ucdrBuffer &buffer) {
  std::array<uint8_t, 2> encapsulation{};
  // Endianess doesn't matter for this since those are single bytes
  ucdr_deserialize_array_uint8_t(&buffer, encapsulation.data(),
                                 encapsulation.size());
  if (encapsulation == SMElement::SCHEME_PL_CDR_LE) {
    buffer.endianness = UCDR_LITTLE_ENDIANNESS;
  } else {
    buffer.endianness = UCDR_BIG_ENDIANNESS;
  }
  // Reuse encapsulation buffer to skip options
  ucdr_deserialize_array_uint8_t(&buffer, encapsulation.data(),
                                 encapsulation.size());
}

void SPDPAgent::processProxyData() {
  if (m_proxyDataBuffer.m_guid.prefix.id == mp_participant->m_guidPrefix.id) {
    return; // Our own packet
  }

  const rtps::ParticipantProxyData *remote_part;
  remote_part =
      mp_participant->findRemoteParticipant(m_proxyDataBuffer.m_guid.prefix);
  if (remote_part != nullptr) {
    SPDP_LOG("Not adding remote participant guid.prefix = %u \n",
             (unsigned int)Guid_t::sum(remote_part->m_guid));
    mp_participant->refreshRemoteParticipantLiveliness(
        m_proxyDataBuffer.m_guid.prefix);
    return; // Already in our list
  }

  if (!mp_participant->addNewRemoteParticipant(m_proxyDataBuffer)) {
    // The participant table is full. Drop the announcement: the remote
    // participant announces again every resend period and is added once
    // lease expiry frees a slot. Spinning here would hold the SPDP lock
    // forever and stop both discovery and lease expiry.
    SPDP_LOG("Failed to add new participant, table full\n");
    return;
  }
  const bool reachable = addProxiesForBuiltInEndpoints();
#if RTPS_STATIC_PEER_DISCOVERY
  updateSedpEndpointProxies(reachable);
#else
  (void)reachable;
#endif
  mp_participant->tryMatchDiscoveredEndpoints();
  m_buildInEndpoints.spdpWriter->setAllChangesToUnsent();
#if SPDP_VERBOSE && RTPS_GLOBAL_VERBOSE
  SPDP_LOG("Added new participant with guid: ");
  printGuidPrefix(m_proxyDataBuffer.m_guid.prefix);
#endif
}

namespace rtps {
namespace {
// Match a local built-in Reader with a remote Writer the participant announced.
void bindRemoteWriter(bool announced, Reader *local, const Guid_t &remote,
                      const LocatorIPv4 &locator) {
  if (announced && local != nullptr && !local->knowWriterId(remote)) {
    local->addNewMatchedWriter(WriterProxy{remote, locator});
  }
}

// Match a local built-in Writer with a remote Reader the participant announced.
void bindRemoteReader(bool announced, Writer *local, const Guid_t &remote,
                      const LocatorIPv4 &locator) {
  if (announced && local != nullptr && !local->knowReaderId(remote)) {
    local->addNewMatchedReader(ReaderProxy{remote, locator});
  }
}
} // namespace
} // namespace rtps

void SPDPAgent::bindRemoteBuiltinEndpoints(const LocatorIPv4 &locator) {
  ParticipantProxyData &remote = m_proxyDataBuffer;
  const GuidPrefix_t &prefix = remote.m_guid.prefix;
  const BuiltInEndpoints &local = m_buildInEndpoints;
  bindRemoteWriter(remote.hasPublicationWriter(), local.sedpPubReader,
                   {prefix, ENTITYID_SEDP_BUILTIN_PUBLICATIONS_WRITER},
                   locator);
  bindRemoteWriter(remote.hasSubscriptionWriter(), local.sedpSubReader,
                   {prefix, ENTITYID_SEDP_BUILTIN_SUBSCRIPTIONS_WRITER},
                   locator);
  bindRemoteWriter(remote.hasParticipantMessageWriter(),
                   local.participantMessageReader,
                   {prefix, ENTITYID_P2P_BUILTIN_PARTICIPANT_MESSAGE_WRITER},
                   locator);
  bindRemoteReader(remote.hasPublicationReader(), local.sedpPubWriter,
                   {prefix, ENTITYID_SEDP_BUILTIN_PUBLICATIONS_READER},
                   locator);
  bindRemoteReader(remote.hasSubscriptionReader(), local.sedpSubWriter,
                   {prefix, ENTITYID_SEDP_BUILTIN_SUBSCRIPTIONS_READER},
                   locator);
  bindRemoteReader(remote.hasParticipantMessageReader(),
                   local.participantMessageWriter,
                   {prefix, ENTITYID_P2P_BUILTIN_PARTICIPANT_MESSAGE_READER},
                   locator);
}

bool SPDPAgent::addProxiesForBuiltInEndpoints() {

  LocatorIPv4 *locator = nullptr;

  // Check if the remote participants has a locator in our subnet
  for (unsigned int i = 0;
       i < m_proxyDataBuffer.m_metatrafficUnicastLocatorList.size(); i++) {
    LocatorIPv4 *l = &(m_proxyDataBuffer.m_metatrafficUnicastLocatorList[i]);
    if (l->isValid() && l->isSameSubnet()) {
      locator = l;
      break;
    }
  }

  if (!locator) {
    return false;
  }

  ip4_addr_t ip4addr = locator->getIp4Address();
  const char *addr = ip4addr_ntoa(&ip4addr);
  SPDP_LOG("Adding IPv4 Locator %s\n", addr);

  bindRemoteBuiltinEndpoints(*locator);
  return true;
}

#if RTPS_STATIC_PEER_DISCOVERY
void SPDPAgent::sendSpdpUnicast() {
  if (!m_buildInEndpoints.spdpWriter) {
    return;
  }

  // Build RTPS DATA submessage with the pre-serialized SPDP participant data.
  // This sends the ESP32's SPDP announcement directly to ROS 2's unicast SPDP
  // port, bypassing WSL2's broken multicast.
  PacketInfo info;
  info.srcPort = getBuiltInMulticastPort();

  ip4_addr_t destIp = transformIP4ToU32(
      Config::REMOTE_PARTICIPANT_IP[0], Config::REMOTE_PARTICIPANT_IP[1],
      Config::REMOTE_PARTICIPANT_IP[2], Config::REMOTE_PARTICIPANT_IP[3]);
  info.destAddr = destIp;
  info.destPort = Config::REMOTE_SPDP_PORT;

  const DataSize_t size = ucdr_buffer_length(&m_microbuffer);
  PBufWrapper payload;
  if (!MessageFactory::addHeader(info.buffer, mp_participant->m_guidPrefix) ||
      !MessageFactory::addSubMessageTimeStamp(info.buffer) ||
      !payload.reserve(size) ||
      !payload.append(m_outputBuffer.data(), size) ||
      !MessageFactory::addSubMessageData(
          info.buffer, payload, false, SequenceNumber_t{0, 1},
          ENTITYID_SPDP_BUILTIN_PARTICIPANT_WRITER, ENTITYID_UNKNOWN)) {
    printf("[SPDP] could not build the unicast SPDP announcement\n");
    return;
  }

  m_buildInEndpoints.spdpWriter->sendRawPacket(info);
}

void SPDPAgent::registerSedpBuiltinEndpoints() {
  // Manually register SEDP builtin endpoint proxies for the pre-configured
  // remote participant. This bypasses addProxiesForBuiltInEndpoints()'s
  // isSameSubnet() check which fails when ESP32 and ROS 2 are on different
  // subnets (e.g. a WSL2 host and the board on different /16 networks).

  LocatorIPv4 remoteLocator;
  remoteLocator.kind = LocatorKind_t::LOCATOR_KIND_UDPv4;
  remoteLocator.address = {Config::REMOTE_PARTICIPANT_IP[0],
                           Config::REMOTE_PARTICIPANT_IP[1],
                           Config::REMOTE_PARTICIPANT_IP[2],
                           Config::REMOTE_PARTICIPANT_IP[3]};

  // We don't know the remote participant's GUID prefix yet (SPDP hasn't
  // arrived). Use a zero prefix; ROS 2 routes SEDP by writer entity ID
  // regardless of GUID prefix for initial matching.
  const GuidPrefix_t zeroPrefix = GUIDPREFIX_UNKNOWN;

  // ESP32's SEDP pub writer → ROS 2's SEDP pub reader
  remoteLocator.port = Config::REMOTE_SEDP_PORT;
  {
    ReaderProxy proxy;
    proxy.remoteReaderGuid = {zeroPrefix,
                              ENTITYID_SEDP_BUILTIN_PUBLICATIONS_READER};
    proxy.remoteLocator = remoteLocator;
    proxy.remoteMulticastLocator = LocatorIPv4{};
    proxy.useMulticast = false;
    proxy.suppressUnicast = false;
    m_buildInEndpoints.sedpPubWriter->addNewMatchedReader(proxy);
  }

  // ESP32's SEDP sub writer → ROS 2's SEDP sub reader
  {
    ReaderProxy proxy;
    proxy.remoteReaderGuid = {zeroPrefix,
                              ENTITYID_SEDP_BUILTIN_SUBSCRIPTIONS_READER};
    proxy.remoteLocator = remoteLocator;
    proxy.remoteMulticastLocator = LocatorIPv4{};
    proxy.useMulticast = false;
    proxy.suppressUnicast = false;
    m_buildInEndpoints.sedpSubWriter->addNewMatchedReader(proxy);
  }

  SPDP_LOG("SEDP builtin endpoints registered for %d.%d.%d.%d:%d",
           Config::REMOTE_PARTICIPANT_IP[0], Config::REMOTE_PARTICIPANT_IP[1],
           Config::REMOTE_PARTICIPANT_IP[2], Config::REMOTE_PARTICIPANT_IP[3],
           Config::REMOTE_SEDP_PORT);
}

void SPDPAgent::updateSedpEndpointProxies(bool reachableByAdvertisedLocator) {
  // The zero-prefix bootstrap proxies only let our SEDP writers announce to
  // the configured peer before its GUID is known. Decide whether the
  // participant that SPDP just revealed is that peer:
  //  - it advertises the configured address: addProxiesForBuiltInEndpoints()
  //    already bound its SEDP endpoints to the advertised locators;
  //  - none of its advertised locators is reachable (for example a ROS 2
  //    host behind WSL2 NAT): reach it through the configured address.
  // Any other participant is unrelated and must not touch the bootstrap
  // routes, which still serve the configured peer.
  const LocatorIPv4 *advertised = nullptr;
  bool advertisesConfiguredAddress = false;
  for (const auto &locator : m_proxyDataBuffer.m_metatrafficUnicastLocatorList) {
    if (!locator.isValid()) {
      continue;
    }
    if (advertised == nullptr) {
      advertised = &locator;
    }
    if (locator.address == Config::REMOTE_PARTICIPANT_IP) {
      advertised = &locator;
      advertisesConfiguredAddress = true;
      break;
    }
  }
  if (reachableByAdvertisedLocator && !advertisesConfiguredAddress) {
    return;
  }

  if (!reachableByAdvertisedLocator) {
    // Reach the peer at the configured address, on the metatraffic port it
    // advertises (the configured SEDP port if it advertises none), and only
    // for the built-in endpoints it announces.
    LocatorIPv4 remoteLocator;
    remoteLocator.kind = LocatorKind_t::LOCATOR_KIND_UDPv4;
    remoteLocator.address = Config::REMOTE_PARTICIPANT_IP;
    remoteLocator.port =
        advertised != nullptr ? advertised->port : Config::REMOTE_SEDP_PORT;
    bindRemoteBuiltinEndpoints(remoteLocator);
  }

  // The configured peer now has real routes; drop the bootstrap ones.
  const GuidPrefix_t bootstrapPrefix{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0};
  if (m_buildInEndpoints.sedpPubWriter != nullptr) {
    m_buildInEndpoints.sedpPubWriter->removeReader(
        {bootstrapPrefix, ENTITYID_SEDP_BUILTIN_PUBLICATIONS_READER});
  }
  if (m_buildInEndpoints.sedpSubWriter != nullptr) {
    m_buildInEndpoints.sedpSubWriter->removeReader(
        {bootstrapPrefix, ENTITYID_SEDP_BUILTIN_SUBSCRIPTIONS_READER});
  }

  SPDP_LOG("SEDP proxies updated for the configured peer");
}
#endif // RTPS_STATIC_PEER_DISCOVERY

void SPDPAgent::addInlineQos() {
  ucdr_serialize_uint16_t(&m_microbuffer, ParameterId::PID_KEY_HASH);
  ucdr_serialize_uint16_t(&m_microbuffer, 16);
  ucdr_serialize_array_uint8_t(&m_microbuffer,
                               mp_participant->m_guidPrefix.id.data(),
                               sizeof(GuidPrefix_t::id));
  ucdr_serialize_array_uint8_t(&m_microbuffer,
                               ENTITYID_BUILD_IN_PARTICIPANT.entityKey.data(),
                               sizeof(EntityId_t::entityKey));
  ucdr_serialize_uint8_t(
      &m_microbuffer,
      static_cast<uint8_t>(ENTITYID_BUILD_IN_PARTICIPANT.entityKind));

  endCurrentList();
}

void SPDPAgent::endCurrentList() {
  ucdr_serialize_uint16_t(&m_microbuffer, ParameterId::PID_SENTINEL);
  ucdr_serialize_uint16_t(&m_microbuffer, 0);
}

void SPDPAgent::addParticipantParameters() {
  const uint16_t zero_options = 0;
  const uint16_t protocolVersionSize =
      sizeof(PROTOCOLVERSION.major) + sizeof(PROTOCOLVERSION.minor);
  const uint16_t vendorIdSize = Config::VENDOR_ID.vendorId.size();
  const uint16_t locatorSize = sizeof(FullLengthLocator);
  const uint16_t durationSize =
      sizeof(Duration_t::seconds) + sizeof(Duration_t::fraction);
  const uint16_t entityKeySize = 3;
  const uint16_t entityKindSize = 1;
  const uint16_t entityIdSize = entityKeySize + entityKindSize;
  const uint16_t guidSize = sizeof(GuidPrefix_t::id) + entityIdSize;

  const FullLengthLocator userUniCastLocator =
      getUserUnicastLocator(mp_participant->m_participantId);
  const FullLengthLocator builtInUniCastLocator =
      getBuiltInUnicastLocator(mp_participant->m_participantId);
  const FullLengthLocator builtInMultiCastLocator =
      getBuiltInMulticastLocator();

  ucdr_serialize_array_uint8_t(&m_microbuffer,
                               rtps::SMElement::SCHEME_PL_CDR_LE.data(),
                               rtps::SMElement::SCHEME_PL_CDR_LE.size());
  ucdr_serialize_uint16_t(&m_microbuffer, zero_options);

  ucdr_serialize_uint16_t(&m_microbuffer, ParameterId::PID_PROTOCOL_VERSION);
  ucdr_serialize_uint16_t(&m_microbuffer, protocolVersionSize + 2);
  ucdr_serialize_uint8_t(&m_microbuffer, PROTOCOLVERSION.major);
  ucdr_serialize_uint8_t(&m_microbuffer, PROTOCOLVERSION.minor);
  m_microbuffer.iterator += 2;      // padding
  m_microbuffer.last_data_size = 4; // to 4 byte

  ucdr_serialize_uint16_t(&m_microbuffer, ParameterId::PID_VENDORID);
  ucdr_serialize_uint16_t(&m_microbuffer, vendorIdSize + 2);
  ucdr_serialize_array_uint8_t(&m_microbuffer,
                               Config::VENDOR_ID.vendorId.data(), vendorIdSize);
  m_microbuffer.iterator += 2;      // padding
  m_microbuffer.last_data_size = 4; // to 4 byte

  ucdr_serialize_uint16_t(&m_microbuffer,
                          ParameterId::PID_DEFAULT_UNICAST_LOCATOR);
  ucdr_serialize_uint16_t(&m_microbuffer, locatorSize);
  ucdr_serialize_array_uint8_t(
      &m_microbuffer, reinterpret_cast<const uint8_t *>(&userUniCastLocator),
      locatorSize);

  ucdr_serialize_uint16_t(&m_microbuffer,
                          ParameterId::PID_METATRAFFIC_UNICAST_LOCATOR);
  ucdr_serialize_uint16_t(&m_microbuffer, locatorSize);
  ucdr_serialize_array_uint8_t(
      &m_microbuffer, reinterpret_cast<const uint8_t *>(&builtInUniCastLocator),
      locatorSize);

  ucdr_serialize_uint16_t(&m_microbuffer,
                          ParameterId::PID_METATRAFFIC_MULTICAST_LOCATOR);
  ucdr_serialize_uint16_t(&m_microbuffer, locatorSize);
  ucdr_serialize_array_uint8_t(
      &m_microbuffer,
      reinterpret_cast<const uint8_t *>(&builtInMultiCastLocator), locatorSize);

  ucdr_serialize_uint16_t(&m_microbuffer,
                          ParameterId::PID_PARTICIPANT_LEASE_DURATION);
  ucdr_serialize_uint16_t(&m_microbuffer, durationSize);
  ucdr_serialize_int32_t(&m_microbuffer,
                         Config::SPDP_DEFAULT_REMOTE_LEASE_DURATION.seconds);
  ucdr_serialize_uint32_t(&m_microbuffer,
                          Config::SPDP_DEFAULT_REMOTE_LEASE_DURATION.fraction);

  ucdr_serialize_uint16_t(&m_microbuffer, ParameterId::PID_PARTICIPANT_GUID);
  ucdr_serialize_uint16_t(&m_microbuffer, guidSize);
  ucdr_serialize_array_uint8_t(&m_microbuffer,
                               mp_participant->m_guidPrefix.id.data(),
                               sizeof(GuidPrefix_t::id));
  ucdr_serialize_array_uint8_t(&m_microbuffer,
                               ENTITYID_BUILD_IN_PARTICIPANT.entityKey.data(),
                               entityKeySize);
  ucdr_serialize_uint8_t(
      &m_microbuffer,
      static_cast<uint8_t>(ENTITYID_BUILD_IN_PARTICIPANT.entityKind));

  ucdr_serialize_uint16_t(&m_microbuffer,
                          ParameterId::PID_BUILTIN_ENDPOINT_SET);
  ucdr_serialize_uint16_t(&m_microbuffer, sizeof(BuildInEndpointSet));
  ucdr_serialize_uint32_t(
      &m_microbuffer, BuildInEndpointSet::DISC_BIE_PARTICIPANT_ANNOUNCER |
                          BuildInEndpointSet::DISC_BIE_PARTICIPANT_DETECTOR |
                          BuildInEndpointSet::DISC_BIE_PUBLICATION_ANNOUNCER |
                          BuildInEndpointSet::DISC_BIE_PUBLICATION_DETECTOR |
                          BuildInEndpointSet::DISC_BIE_SUBSCRIPTION_ANNOUNCER |
                          BuildInEndpointSet::DISC_BIE_SUBSCRIPTION_DETECTOR |
                          BuildInEndpointSet::BIE_PARTICIPANT_MESSAGE_DATA_WRITER |
                          BuildInEndpointSet::BIE_PARTICIPANT_MESSAGE_DATA_READER);

  endCurrentList();
}

#undef SPDP_VERBOSE
