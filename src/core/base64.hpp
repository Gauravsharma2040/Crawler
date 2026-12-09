#pragma once
#include <openssl/evp.h>
#include <string>
#include <string_view>
#include <vector>

namespace core {

inline std::string base64_encode(std::string_view input) {
    const int out_len = 4 * static_cast<int>((input.size() + 2) / 3);
    std::string out(static_cast<std::size_t>(out_len), '\0');
    int written = EVP_EncodeBlock(reinterpret_cast<unsigned char*>(out.data()),
                                  reinterpret_cast<const unsigned char*>(input.data()),
                                  static_cast<int>(input.size()));
    if (written > 0) out.resize(static_cast<std::size_t>(written));
    return out;
}

inline std::string base64_decode(std::string_view input) {
    std::vector<unsigned char> out(input.size());
    const int written = EVP_DecodeBlock(
        out.data(), reinterpret_cast<const unsigned char*>(input.data()),
        static_cast<int>(input.size()));
    if (written < 0) return {};
    std::size_t len = static_cast<std::size_t>(written);
    while (len > 0 && out[len - 1] == '\0') --len;
    return std::string(reinterpret_cast<char*>(out.data()), len);
}

} // namespace core