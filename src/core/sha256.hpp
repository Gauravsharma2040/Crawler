#pragma once
#include <string>
#include <string_view>

namespace core {

// SHA-256 digest as lowercase hex (64 chars). Used for durable dedupe keys.
[[nodiscard]] std::string sha256_hex(std::string_view data);

} // namespace core