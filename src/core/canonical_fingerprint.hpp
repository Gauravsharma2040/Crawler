#pragma once
#include "core/sha256.hpp"
#include <string>
#include <string_view>

namespace core {

// Stable dedupe / task id for a canonical crawl URL.
inline std::string canonical_fingerprint(std::string_view canonical_url) {
    return sha256_hex(canonical_url);
}

} // namespace core