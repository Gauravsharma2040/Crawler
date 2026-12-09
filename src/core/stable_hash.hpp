#pragma once
#include <cstdint>
#include <string_view>

namespace core {

// FNV-1a 64-bit — deterministic across processes and stdlib builds.
inline std::uint64_t fnv1a_64(std::string_view data) {
    std::uint64_t hash = 14695981039346656037ull;
    for (unsigned char byte : data) {
        hash ^= byte;
        hash *= 1099511628211ull;
    }
    return hash;
}

} // namespace core