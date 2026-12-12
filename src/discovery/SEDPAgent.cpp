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

#include "rtps/discovery/SEDPAgent.h"
#include "rtps/discovery/EndpointDisposal.h"
#include "rtps/discovery/QoSCompatibility.h"
#include "rtps/discovery/TopicData.h"
#include "rtps/entities/Participant.h"
#include "rtps/entities/QosTime.h"
#include "rtps/entities/Reader.h"
#include "rtps/entities/Writer.h"
#include "rtps/messages/MessageTypes.h"
#include "rtps/utils/Log.h"
#include "ucdr/microcdr.h"

using rtps::SEDPAgent;

#if SEDP_VERBOSE && RTPS_GLOBAL_VERBOSE
#define SEDP_LOG(...)                                                          \
  if (true) {                                                                  \
    printf("[SEDP] ");                                                         \
    printf(__VA_ARGS__);                                                       \
    printf("\n");                                                              \
  }
#else
#define SEDP_LOG(...) //
#endif

SEDPAgent::~SEDPAgent() {
  if (m_mutexCreated) {
    sys_mutex_free(&m_mutex);
  }
}

bool SEDPAgent::init(Participant &part, const BuiltInEndpoints &endpoints) {
  if (!m_mutexCreated) {
    if (sys_mutex_new(&m_mutex) != ERR_OK) {
      SEDP_LOG("SEDPAgent failed to create mutex\n");
      return false;
    }
    m_mutexCreated = true;
  }

  m_part = &part;
  m_endpoints = endpoints;
  if (m_endpoints.sedpPubReader != nullptr) {
    m_endpoints.sedpPubReader->registerCallback(receiveCallbackPublisher, this);
  }
  if (m_endpoints.sedpSubReader != nullptr) {
    m_endpoints.sedpSubReader->registerCallback(receiveCallbackSubscriber,
                                                this);
  }
  return true;
}

void SEDPAgent::registerOnNewPublisherMatchedCallback(
    void (*callback)(void *arg), void *args) {
  mfp_onNewPublisherCallback = callback;
  m_onNewPublisherArgs = args;
}

void SEDPAgent::registerOnNewSubscriberMatchedCallback(
    void (*callback)(void *arg), void *args) {
  mfp_onNewSubscriberCallback = callback;
  m_onNewSubscriberArgs = args;
}

void SEDPAgent::receiveCallbackPublisher(void *callee,
                                         const ReaderCacheChange &cacheChange) {
  auto agent = static_cast<SEDPAgent *>(callee);
  agent->onNewPublisher(cacheChange);
}

void SEDPAgent::receiveCallbackSubscriber(
    void *callee, const ReaderCacheChange &cacheChange) {
  auto agent = static_cast<SEDPAgent *>(callee);
  agent->onNewSubscriber(cacheChange);
}

void SEDPAgent::onNewPublisher(const ReaderCacheChange &change) {
  Lock lock{m_mutex};
  if (removeDisposedEndpoint(change, true)) {
    return;
  }
#if SEDP_VERBOSE
  SEDP_LOG("New publisher\n");
#endif

  if (!change.copyInto(m_buffer, sizeof(m_buffer) / sizeof(m_buffer[0]))) {
#if SEDP_VERBOSE
    SEDP_LOG("EDPAgent: Buffer too small.\n");
#endif
    return;
  }
  ucdrBuffer cdrBuffer;
  ucdr_init_buffer(&cdrBuffer, m_buffer, sizeof(m_buffer));

  TopicData topicData;
  if (topicData.readFromUcdrBuffer(cdrBuffer)) {
    onNewPublisher(topicData);
  }
}

void SEDPAgent::addUnmatchedRemoteWriter(const TopicData &writerData) {
  for (const auto &proxy : m_unmatchedRemoteWriters) {
    if (proxy.endpointGuid == writerData.endpointGuid) {
      return;
    }
  }
  if (m_unmatchedRemoteWriters.isFull()) {
#if SEDP_VERBOSE
    SEDP_LOG("List of unmatched remote writers is full.\n");
#endif
    return;
  }
  SEDP_LOG("Adding unmatched remote writer %s %s.\n", writerData.topicName,
           writerData.typeName);
  m_unmatchedRemoteWriters.add(TopicDataCompressed(writerData));
}

void SEDPAgent::addUnmatchedRemoteReader(const TopicData &readerData) {
  for (const auto &proxy : m_unmatchedRemoteReaders) {
    if (proxy.endpointGuid == readerData.endpointGuid) {
      return;
    }
  }
  if (m_unmatchedRemoteReaders.isFull()) {
#if SEDP_VERBOSE
    SEDP_LOG("List of unmatched remote readers is full.\n");
#endif
    return;
  }
  SEDP_LOG("Adding unmatched remote reader %s %s.\n", readerData.topicName,
           readerData.typeName);
  m_unmatchedRemoteReaders.add(TopicDataCompressed(readerData));
}

void SEDPAgent::removeUnmatchedEntitiesOfParticipant(
    const GuidPrefix_t &guidPrefix) {
  Lock lock{m_mutex};
  removeUnmatchedEntitiesOfParticipantLocked(guidPrefix);
}

void SEDPAgent::removeUnmatchedEntitiesOfParticipantLocked(
    const GuidPrefix_t &guidPrefix) {
  auto isElementToRemove = [&](const TopicDataCompressed &topicData) {
    return topicData.endpointGuid.prefix == guidPrefix;
  };

  auto thunk = [](void *arg, const TopicDataCompressed &value) {
    return (*static_cast<decltype(isElementToRemove) *>(arg))(value);
  };

  m_unmatchedRemoteReaders.remove(thunk, &isElementToRemove);
  m_unmatchedRemoteWriters.remove(thunk, &isElementToRemove);
}

// Called with m_mutex held. Returns true when change was not a new or updated
// endpoint, so the caller has nothing left to do with it.
bool SEDPAgent::removeDisposedEndpoint(const ReaderCacheChange &change,
                                       bool isWriter) {
  if (change.kind == ChangeKind_t::ALIVE) {
    return false;
  }
  const uint8_t *key = change.keyHash;
  std::array<uint8_t, 16> serializedKey{};
  if (key == nullptr &&
      endpointGuidFromSerializedKey(change.getData(), change.getDataSize(),
                                    serializedKey)) {
    key = serializedKey.data();
  }
  Guid_t endpointGuid{};
  if (!disposedEndpointGuid(change.kind, key, change.writerGuid.prefix,
                            endpointGuid)) {
    return true;
  }
  auto isElementToRemove = [&](const TopicDataCompressed &topicData) {
    return topicData.endpointGuid == endpointGuid;
  };
  auto thunk = [](void *arg, const TopicDataCompressed &value) {
    return (*static_cast<decltype(isElementToRemove) *>(arg))(value);
  };
  if (isWriter) {
    m_unmatchedRemoteWriters.remove(thunk, &isElementToRemove);
    m_part->removeRemoteWriter(endpointGuid);
  } else {
    m_unmatchedRemoteReaders.remove(thunk, &isElementToRemove);
    m_part->removeRemoteReader(endpointGuid);
  }
  return true;
}

uint32_t SEDPAgent::getNumRemoteUnmatchedReaders() {
  return m_unmatchedRemoteReaders.getNumElements();
}

uint32_t SEDPAgent::getNumRemoteUnmatchedWriters() {
  return m_unmatchedRemoteWriters.getNumElements();
}

void SEDPAgent::onNewPublisher(const TopicData &writerData) {
  // TODO Is it okay to add Endpoint if the respective participant is unknown
  // participant?
  if (!m_part->findRemoteParticipant(writerData.endpointGuid.prefix)) {
    addUnmatchedRemoteWriter(writerData);
    return;
  }
#if SEDP_VERBOSE
  SEDP_LOG("PUB T/D %s/%s", writerData.topicName, writerData.typeName);
#endif
  // Retain every discovered endpoint, including one that already matched, so
  // a local Reader created later can establish its own WriterProxy.
  addUnmatchedRemoteWriter(writerData);
  m_part->forEachReader([&](Reader &reader) {
    if (!reader.m_attributes.matchesTopicOf(writerData) ||
        !qosPoliciesCompatible(writerData, reader.m_attributes) ||
        reader.knowWriterId(writerData.endpointGuid)) {
      return;
    }
    if (!reader.addNewMatchedWriter(
            WriterProxy{writerData.endpointGuid, writerData.unicastLocator,
                        writerData.livelinessKind,
                        qosDurationToMs(writerData.livelinessSec,
                                        writerData.livelinessFraction)})) {
      SEDP_LOG("WriterProxy did not admit publisher (capacity) [%s]\n",
               writerData.topicName);
      return;
    }
    m_part->addWriterToReaderMapping(writerData.endpointGuid, &reader);
    if (mfp_onNewPublisherCallback != nullptr) {
      mfp_onNewPublisherCallback(m_onNewPublisherArgs);
    }
  });
}

void SEDPAgent::onNewSubscriber(const ReaderCacheChange &change) {
  Lock lock{m_mutex};
  if (removeDisposedEndpoint(change, false)) {
    return;
  }
#if SEDP_VERBOSE
  SEDP_LOG("New subscriber\n");
#endif

  if (!change.copyInto(m_buffer, sizeof(m_buffer) / sizeof(m_buffer[0]))) {
#if SEDP_VERBOSE
    SEDP_LOG("SEDPAgent: Buffer too small.");
#endif
    return;
  }
  ucdrBuffer cdrBuffer;
  ucdr_init_buffer(&cdrBuffer, m_buffer, sizeof(m_buffer));

  TopicData topicData;
  if (topicData.readFromUcdrBuffer(cdrBuffer)) {
    onNewSubscriber(topicData);
  }
}

void SEDPAgent::onNewSubscriber(const TopicData &readerData) {
  if (!m_part->findRemoteParticipant(readerData.endpointGuid.prefix)) {
    addUnmatchedRemoteReader(readerData);
    return;
  }
#if SEDP_VERBOSE
  SEDP_LOG("SUB T/D %s/%s", readerData.topicName, readerData.typeName);
#endif
  addUnmatchedRemoteReader(readerData);
  m_part->forEachWriter([&](Writer &candidate) {
    if (!candidate.m_attributes.matchesTopicOf(readerData) ||
        !qosPoliciesCompatible(candidate.m_attributes, readerData) ||
        candidate.knowReaderId(readerData.endpointGuid)) {
      return;
    }
    bool matched = false;
    if (readerData.multicastLocator.kind ==
        rtps::LocatorKind_t::LOCATOR_KIND_UDPv4) {
      matched = candidate.addNewMatchedReader(
          ReaderProxy{readerData.endpointGuid, readerData.unicastLocator,
                      readerData.multicastLocator,
                      readerData.reliabilityKind,
                      readerData.durabilityKind});
    } else {
      matched = candidate.addNewMatchedReader(
          ReaderProxy{readerData.endpointGuid, readerData.unicastLocator,
                      readerData.reliabilityKind,
                      readerData.durabilityKind});
    }
    if (!matched) {
      SEDP_LOG("ReaderProxy did not admit subscriber (capacity) [%s]\n",
               readerData.topicName);
      return;
    }
    if (mfp_onNewSubscriberCallback != nullptr) {
      mfp_onNewSubscriberCallback(m_onNewSubscriberArgs);
    }
  });
}

void SEDPAgent::tryMatchUnmatchedEndpoints() {
  Lock lock{m_mutex};
  tryMatchUnmatchedEndpointsLocked();
}

void SEDPAgent::tryMatchUnmatchedEndpointsLocked() {
  // Try to match remote readers with local writers. Endpoints whose
  // participant SPDP has not discovered yet stay cached: matching them now
  // would create proxies without a tracked participant lease.
  for (auto &proxy : m_unmatchedRemoteReaders) {
    if (m_part->findRemoteParticipant(proxy.endpointGuid.prefix) == nullptr) {
      continue;
    }
    m_part->forEachWriter([&](Writer &writer) {
      if (!proxy.matchesTopicOf(writer.m_attributes) ||
          !qosPoliciesCompatible(writer.m_attributes, proxy) ||
          writer.knowReaderId(proxy.endpointGuid)) {
        return;
      }
      const bool matched = writer.addNewMatchedReader(
          ReaderProxy{proxy.endpointGuid, proxy.unicastLocator,
                      proxy.multicastLocator, proxy.reliabilityKind,
                      proxy.durabilityKind});
      if (matched && mfp_onNewSubscriberCallback != nullptr) {
        mfp_onNewSubscriberCallback(m_onNewSubscriberArgs);
      }
    });
  }

  // Try to match remote writers with every compatible local reader.
  for (auto &proxy : m_unmatchedRemoteWriters) {
    if (m_part->findRemoteParticipant(proxy.endpointGuid.prefix) == nullptr) {
      continue;
    }
    m_part->forEachReader([&](Reader &reader) {
      if (!proxy.matchesTopicOf(reader.m_attributes) ||
          !qosPoliciesCompatible(proxy, reader.m_attributes) ||
          reader.knowWriterId(proxy.endpointGuid)) {
        return;
      }
      const bool matched = reader.addNewMatchedWriter(
          WriterProxy{proxy.endpointGuid, proxy.unicastLocator,
                      proxy.livelinessKind,
                      qosDurationToMs(proxy.livelinessSec,
                                      proxy.livelinessFraction)});
      if (!matched) {
        return;
      }
      m_part->addWriterToReaderMapping(proxy.endpointGuid, &reader);
      if (mfp_onNewPublisherCallback != nullptr) {
        mfp_onNewPublisherCallback(m_onNewPublisherArgs);
      }
    });
  }
}

bool SEDPAgent::addWriter(Writer &writer) {
  Lock lock{m_mutex};
  if (!announceWriterLocked(writer)) {
    return false;
  }
  tryMatchUnmatchedEndpointsLocked();
  return true;
}

bool SEDPAgent::addReader(Reader &reader) {
  Lock lock{m_mutex};
  if (!announceReaderLocked(reader)) {
    return false;
  }
  tryMatchUnmatchedEndpointsLocked();
  return true;
}

bool SEDPAgent::announceWriterLocked(const Writer &writer) {
  const EntityKind_t kind = writer.m_attributes.endpointGuid.entityId.entityKind;
  if (kind == EntityKind_t::BUILD_IN_WRITER_WITH_KEY ||
      kind == EntityKind_t::BUILD_IN_WRITER_WITHOUT_KEY) {
    return true; // Built-in endpoints are not announced through SEDP
  }
  return announceEndpointLocked(m_endpoints.sedpPubWriter, writer.m_attributes,
                                "addWriter");
}

bool SEDPAgent::announceReaderLocked(const Reader &reader) {
  const EntityKind_t kind = reader.m_attributes.endpointGuid.entityId.entityKind;
  if (kind == EntityKind_t::BUILD_IN_READER_WITH_KEY ||
      kind == EntityKind_t::BUILD_IN_READER_WITHOUT_KEY) {
    return true; // Built-in endpoints are not announced through SEDP
  }
  return announceEndpointLocked(m_endpoints.sedpSubWriter, reader.m_attributes,
                                "addReader");
}

bool SEDPAgent::announceEndpointLocked(Writer *sedpWriter,
                                       const TopicData &attributes,
                                       const char *operation) {
  if (sedpWriter == nullptr) {
    printf("[SEDP] %s: no SEDP writer to announce with\n", operation);
    return false;
  }
  SEDP_LOG("%s: topic=%s type=%s entity=0x%02x%02x%02x", operation,
           attributes.topicName, attributes.typeName,
           attributes.endpointGuid.entityId.entityKey[0],
           attributes.endpointGuid.entityId.entityKey[1],
           attributes.endpointGuid.entityId.entityKey[2]);

  ucdrBuffer microbuffer;
  ucdr_init_buffer(&microbuffer, m_buffer,
                   sizeof(m_buffer) / sizeof(m_buffer[0]));
  const uint16_t zero_options = 0;
  ucdr_serialize_array_uint8_t(&microbuffer,
                               rtps::SMElement::SCHEME_PL_CDR_LE.data(),
                               rtps::SMElement::SCHEME_PL_CDR_LE.size());
  ucdr_serialize_uint16_t(&microbuffer, zero_options);
  if (!attributes.serializeIntoUcdrBuffer(microbuffer)) {
    printf("[SEDP] %s: endpoint QoS serialization failed\n", operation);
    return false;
  }
  const DataSize_t size = ucdr_buffer_length(&microbuffer);
  if (sedpWriter->newChange(ChangeKind_t::ALIVE, m_buffer, size) == nullptr) {
    printf("[SEDP] %s: the SEDP writer did not accept the announcement\n",
           operation);
    return false;
  }
  SEDP_LOG("%s: announcement queued (%u bytes)\n", operation,
           (unsigned int)size);
  return true;
}
