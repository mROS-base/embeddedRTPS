#ifndef RTPS_DISCOVERY_ENDPOINTDISPOSAL_H
#define RTPS_DISCOVERY_ENDPOINTDISPOSAL_H

#include "rtps/common/types.h"

#include <cstring>

namespace rtps {

// A remote participant announces that one of its endpoints is gone with a
// disposed or unregistered SEDP change whose key hash is the endpoint GUID
// (DDSI-RTPS 9.6.3.3). Returns that GUID in endpointGuid. Changes that are
// still alive, carry no key hash, or name an endpoint of another participant
// are not disposals; neither is a key-only change without a status (INVALID).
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
