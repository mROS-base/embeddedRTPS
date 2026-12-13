#ifndef RTPS_STATIC_PEER_DISCOVERY_H
#define RTPS_STATIC_PEER_DISCOVERY_H

#include "rtps/config.h"

// Optional discovery through one preconfigured peer, for networks that drop
// UDP multicast (for example a ROS 2 host running under WSL2). When enabled,
// the participant sends its SPDP announcement by unicast, installs SEDP routes
// to the peer before SPDP completes, and keeps a unicast fallback route for
// samples written before the SEDP reader proxy exists.
//
// Disabled by default. A deployment that needs it adds
//   #define RTPS_STATIC_PEER_DISCOVERY 1
// to its rtps/config.h and defines Config::REMOTE_PARTICIPANT_IP,
// Config::REMOTE_SPDP_PORT, Config::REMOTE_SEDP_PORT and
// Config::REMOTE_USER_DATA_PORT there.
#ifndef RTPS_STATIC_PEER_DISCOVERY
#define RTPS_STATIC_PEER_DISCOVERY 0
#endif

#endif // RTPS_STATIC_PEER_DISCOVERY_H
