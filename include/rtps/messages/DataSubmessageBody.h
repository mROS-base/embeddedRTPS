#ifndef RTPS_MESSAGES_DATASUBMESSAGEBODY_H
#define RTPS_MESSAGES_DATASUBMESSAGEBODY_H

#include "rtps/common/types.h"
#include "rtps/messages/MessageTypes.h"

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>

namespace rtps {

constexpr uint8_t DATA_FLAG_KEY = 1 << 3;
constexpr uint16_t PID_SENTINEL_VALUE = 0x0001;
constexpr uint16_t PID_KEY_HASH_VALUE = 0x0070;
constexpr uint16_t PID_STATUS_INFO_VALUE = 0x0071;
constexpr uint32_t STATUS_INFO_DISPOSED = 1u << 0;
constexpr uint32_t STATUS_INFO_UNREGISTERED = 1u << 1;
constexpr size_t KEY_HASH_SIZE = 16;

// What a DATA submessage carries besides its fixed header fields: the inline
// QoS that built-in endpoints use (key hash, status info) and the location
// of the serialized payload, if any.
struct DataSubmessageBody {
  const uint8_t *payload = nullptr;
  size_t payloadSize = 0;
  bool hasKeyHash = false;
  std::array<uint8_t, KEY_HASH_SIZE> keyHash{};
  uint32_t statusInfo = 0;
  // K flag without D flag: the payload is the serialized key, not a sample.
  bool keyOnly = false;

  ChangeKind_t changeKind() const {
    if ((statusInfo & STATUS_INFO_DISPOSED) != 0) {
      return ChangeKind_t::NOT_ALIVE_DISPOSED;
    }
    if ((statusInfo & STATUS_INFO_UNREGISTERED) != 0) {
      return ChangeKind_t::NOT_ALIVE_UNREGISTERED;
    }
    // A key without a sample and without a status change carries nothing to
    // apply. It is still delivered, so a reliable reader consumes its
    // sequence number.
    if (keyOnly) {
      return ChangeKind_t::INVALID;
    }
    return ChangeKind_t::ALIVE;
  }
};

namespace detail {
inline uint16_t readUint16(const uint8_t *p, bool littleEndian) {
  return littleEndian ? static_cast<uint16_t>(p[0] | (p[1] << 8))
                      : static_cast<uint16_t>((p[0] << 8) | p[1]);
}
} // namespace detail

// body points right after the submessage header (at extraFlags); bodySize is
// octetsToNextHeader and flags the submessage flags. Returns false when the
// submessage is malformed.
inline bool parseDataSubmessageBody(const uint8_t *body, size_t bodySize,
                                    uint8_t flags, DataSubmessageBody &out) {
  out = DataSubmessageBody{};
  if (body == nullptr || bodySize < 4) {
    return false;
  }
  const bool littleEndian = (flags & FLAG_LITTLE_ENDIAN) != 0;
  const uint16_t octetsToInlineQos = detail::readUint16(body + 2, littleEndian);
  size_t offset = 4 + static_cast<size_t>(octetsToInlineQos);
  if (offset > bodySize) {
    return false;
  }
  if ((flags & FLAG_INLINE_QOS) != 0) {
    while (true) {
      if (bodySize - offset < 4) {
        return false; // no PID_SENTINEL
      }
      const uint16_t pid = detail::readUint16(body + offset, littleEndian);
      const uint16_t length =
          detail::readUint16(body + offset + 2, littleEndian);
      offset += 4;
      if (pid == PID_SENTINEL_VALUE) {
        break;
      }
      if (bodySize - offset < length) {
        return false;
      }
      const uint8_t *value = body + offset;
      if (pid == PID_KEY_HASH_VALUE && length >= KEY_HASH_SIZE) {
        out.hasKeyHash = true;
        std::memcpy(out.keyHash.data(), value, KEY_HASH_SIZE);
      } else if (pid == PID_STATUS_INFO_VALUE && length >= 4) {
        // StatusInfo_t is an octet array: the flags are in the last octet,
        // whatever the submessage endianness.
        out.statusInfo = (static_cast<uint32_t>(value[0]) << 24) |
                         (static_cast<uint32_t>(value[1]) << 16) |
                         (static_cast<uint32_t>(value[2]) << 8) | value[3];
      }
      offset += length;
    }
  }
  out.keyOnly = (flags & DATA_FLAG_KEY) != 0 && (flags & FLAG_DATA_PAYLOAD) == 0;
  if ((flags & (FLAG_DATA_PAYLOAD | DATA_FLAG_KEY)) != 0) {
    out.payload = body + offset;
    out.payloadSize = bodySize - offset;
  }
  return true;
}

} // namespace rtps

#endif // RTPS_MESSAGES_DATASUBMESSAGEBODY_H
