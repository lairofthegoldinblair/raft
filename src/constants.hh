#ifndef __RAFT_CONSTANTS_HH__
#define __RAFT_CONSTANTS_HH__

#include <cstdint>
#include <limits>

namespace raft {
  inline constexpr std::size_t INVALID_PEER_ID = std::numeric_limits<std::size_t>::max();
}

#endif
