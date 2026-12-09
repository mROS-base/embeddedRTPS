#ifndef RTPS_MESSAGES_PARTICIPANTMESSAGE_H
#define RTPS_MESSAGES_PARTICIPANTMESSAGE_H

#include "rtps/common/types.h"

#include <cstddef>
#include <cstdint>
#include <cstring>

namespace rtps {

// ParticipantMessageData (RTPS 2.2, 9.6.2.1), carried by the built-in
// participant-message endpoint (BuiltinParticipantMessageWriter/Reader):
//   encapsulation(4) | guidPrefix(12) | kind octet[4] | data sequence
// The kind octets are 00 00 00 01 for AUTOMATIC and 00 00 00 02 for
// MANUAL_BY_PARTICIPANT liveliness.
constexpr uint32_t PARTICIPANT_MESSAGE_KIND_AUTOMATIC = 1;
constexpr uint32_t PARTICIPANT_MESSAGE_KIND_MANUAL_BY_PARTICIPANT = 2;
constexpr size_t PARTICIPANT_MESSAGE_MIN_SIZE = 4 + 12 + 4;
constexpr size_t PARTICIPANT_MESSAGE_SIZE = PARTICIPANT_MESSAGE_MIN_SIZE + 4;

inline bool serializeParticipantMessage(const GuidPrefix_t &prefix,
                                        uint32_t kind, uint8_t *out,
                                        size_t capacity) {
  if (out == nullptr || capacity < PARTICIPANT_MESSAGE_SIZE) {
    return false;
  }
  // CDR_LE encapsulation; every following field is endian-neutral.
  out[0] = 0x00;
  out[1] = 0x01;
  out[2] = 0x00;
  out[3] = 0x00;
  std::memcpy(out + 4, prefix.id.data(), prefix.id.size());
  out[16] = static_cast<uint8_t>(kind >> 24);
  out[17] = static_cast<uint8_t>(kind >> 16);
  out[18] = static_cast<uint8_t>(kind >> 8);
  out[19] = static_cast<uint8_t>(kind);
  std::memset(out + 20, 0, 4); // empty data sequence
  return true;
}

inline bool parseParticipantMessage(const uint8_t *data, size_t size,
                                    GuidPrefix_t &prefix, uint32_t &kind) {
  if (data == nullptr || size < PARTICIPANT_MESSAGE_MIN_SIZE) {
    return false;
  }
  std::memcpy(prefix.id.data(), data + 4, prefix.id.size());
  kind = (static_cast<uint32_t>(data[16]) << 24) |
         (static_cast<uint32_t>(data[17]) << 16) |
         (static_cast<uint32_t>(data[18]) << 8) |
         static_cast<uint32_t>(data[19]);
  return true;
}

// Liveliness kind (TopicData::livelinessKind) of the Writers that a
// participant message asserts; false for kinds that assert none.
inline bool livelinessKindAssertedBy(uint32_t participantMessageKind,
                                     uint32_t &livelinessKind) {
  if (participantMessageKind == PARTICIPANT_MESSAGE_KIND_AUTOMATIC) {
    livelinessKind = 0;
    return true;
  }
  if (participantMessageKind ==
      PARTICIPANT_MESSAGE_KIND_MANUAL_BY_PARTICIPANT) {
    livelinessKind = 1;
    return true;
  }
  return false;
}

// Locate the serialized payload of a DATA submessage body that may carry
// inline QoS. body points at extraFlags (right after the submessage header)
// and bodySize is octetsToNextHeader. Returns false when malformed.
inline bool locateDataPayload(const uint8_t *body, size_t bodySize,
                              bool littleEndian, bool hasInlineQos,
                              const uint8_t *&payload, size_t &payloadSize) {
  if (body == nullptr || bodySize < 4) {
    return false;
  }
  const uint16_t octetsToInlineQos =
      littleEndian ? static_cast<uint16_t>(body[2] | (body[3] << 8))
                   : static_cast<uint16_t>((body[2] << 8) | body[3]);
  size_t offset = 4 + static_cast<size_t>(octetsToInlineQos);
  if (offset > bodySize) {
    return false;
  }
  if (hasInlineQos) {
    while (true) {
      if (bodySize - offset < 4) {
        return false;
      }
      const uint8_t *param = body + offset;
      const uint16_t pid =
          littleEndian ? static_cast<uint16_t>(param[0] | (param[1] << 8))
                       : static_cast<uint16_t>((param[0] << 8) | param[1]);
      const uint16_t length =
          littleEndian ? static_cast<uint16_t>(param[2] | (param[3] << 8))
                       : static_cast<uint16_t>((param[2] << 8) | param[3]);
      offset += 4;
      if (pid == 0x0001) { // PID_SENTINEL
        break;
      }
      if (bodySize - offset < length) {
        return false;
      }
      offset += length;
    }
  }
  payload = body + offset;
  payloadSize = bodySize - offset;
  return true;
}

} // namespace rtps

#endif // RTPS_MESSAGES_PARTICIPANTMESSAGE_H
