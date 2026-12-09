#pragma once
#include <string>
#include <string_view>

namespace discovery {

// Extracts the first JSON string value for "url" from a CDX/index JSON line.
inline std::string url_from_json_line(std::string_view line) {
    constexpr std::string_view marker = "\"url\":\"";
    const std::size_t start = line.find(marker);
    if (start == std::string_view::npos) return {};
    std::size_t pos = start + marker.size();
    std::string url;
    while (pos < line.size() && line[pos] != '"') {
        if (line[pos] == '\\' && pos + 1 < line.size()) {
            url.push_back(line[pos + 1]);
            pos += 2;
            continue;
        }
        url.push_back(line[pos++]);
    }
    return url;
}

} // namespace discovery