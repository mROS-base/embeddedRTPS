#ifndef RTPS_DISCOVERY_ENDPOINTDISPOSAL_H
#define RTPS_DISCOVERY_ENDPOINTDISPOSAL_H

#include "rtps/common/types.h"

#include <array>
#include <cstddef>
#include <cstring>

namespace rtps {

// A disposal may carry the serialized key instead of a key hash (DDSI-RTPS
// 9.6.3.3). For SEDP that is a parameter list (PL_CDR_BE or PL_CDR_LE) with
// PID_ENDPOINT_GUID. Copies the GUID into key; false when the payload is not
// such a list or has no complete PID_ENDPOINT_GUID.
inline bool endpointGuidFromSerializedKey(const uint8_t *payload, size_t size,
                                          std::array<uint8_t, 16> &key) {
  constexpr uint16_t PID_SENTINEL = 0x0001;
  constexpr uint16_t PID_ENDPOINT_GUID = 0x005a;
  if (payload == nullptr || size < 4 || payload[0] != 0x00 ||
      (payload[1] != 0x02 && payload[1] != 0x03)) {
    return false;
  }
  const bool littleEndian = payload[1] == 0x03;
  auto read16 = [&](size_t at) {
    return littleEndian
               ? static_cast<uint16_t>(payload[at] | (payload[at + 1] << 8))
               : static_cast<uint16_t>((payload[at] << 8) | payload[at + 1]);
  };
  size_t pos = 4;
  while (pos + 4 <= size) {
    const uint16_t pid = read16(pos);
    const uint16_t length = read16(pos + 2);
    pos += 4;
    if (pid == PID_SENTINEL || length > size - pos) {
      return false;
    }
    if (pid == PID_ENDPOINT_GUID) {
      if (length < key.size()) {
        return false;
      }
      std::memcpy(key.data(), payload + pos, key.size());
      return true;
    }
    pos += length;
  }
  return false;
}

// A remote participant announces that one of its endpoints is gone with a
// disposed or unregistered SEDP change keyed by the endpoint GUID (DDSI-RTPS
// 9.6.3.3): keyHash is the key hash, or the GUID read from the serialized
// key. Returns that GUID in endpointGuid. Changes that are still alive, carry
// no key, or name an endpoint of another participant are not disposals;
// neither is a key-only change without a status (INVALID).
inline bool disposedEndpointGuid(ChangeKind_t kind, const uint8_t *keyHash,
                                 const GuidPrefix_t &sourcePrefix,
                                 Guid_t &endpointGuid) {
  if ((kind != ChangeKind_t::NOT_ALIVE_DISPOSED &&
       kind != ChangeKind_t::NOT_ALIVE_UNREGISTERED) ||
      keyHash == nullptr) {
    return false;
  }
  Guid_t guid{};
  std::memcpy(guid.prefix.id.data(), keyHash, guid.prefix.id.size());
  std::memcpy(guid.entityId.entityKey.data(), keyHash + 12,
              guid.entityId.entityKey.size());
  guid.entityId.entityKind = static_cast<EntityKind_t>(keyHash[15]);
  if (!(guid.prefix == sourcePrefix)) {
    return false;
  }
  endpointGuid = guid;
  return true;
}

} // namespace rtps

#endif // RTPS_DISCOVERY_ENDPOINTDISPOSAL_H
