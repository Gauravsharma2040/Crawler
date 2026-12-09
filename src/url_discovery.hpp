#pragma once

#include <algorithm>
#include <cctype>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <curl/curl.h>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>
#include <zlib.h>

namespace discovery {

constexpr size_t RobotsBodyLimit = 1024 * 1024;
constexpr size_t SitemapBodyLimit = 50ull * 1024 * 1024;

struct TextResponse {
    long status = 0;
    std::string body;
    bool transport_ok = false;
};

namespace detail {
    struct BoundedBody {
        std::string value;
        size_t limit;
        bool exceeded = false;
    };

    inline size_t append_bounded(void* contents, size_t size, size_t count, void* user_data) {
        auto* body = static_cast<BoundedBody*>(user_data);
        const size_t bytes = size * count;
        if (bytes > body->limit - std::min(body->limit, body->value.size())) {
            body->exceeded = true;
            return 0;
        }
        body->value.append(static_cast<const char*>(contents), bytes);
        return bytes;
    }

    inline std::string trim(std::string_view value) {
        size_t first = 0;
        size_t last = value.size();
        while (first < last && std::isspace(static_cast<unsigned char>(value[first]))) ++first;
        while (last > first && std::isspace(static_cast<unsigned char>(value[last - 1]))) --last;
        return std::string(value.substr(first, last - first));
    }

    inline std::string lower(std::string value) {
        std::transform(value.begin(), value.end(), value.begin(), [](unsigned char c) {
            return static_cast<char>(std::tolower(c));
        });
        return value;
    }

    inline bool wildcard_match(std::string_view pattern, std::string_view value) {
        const bool anchored_end = !pattern.empty() && pattern.back() == '$';
        if (anchored_end) pattern.remove_suffix(1);

        size_t p = 0;
        size_t v = 0;
        size_t star = std::string_view::npos;
        size_t retry_value = 0;
        while (v < value.size()) {
            if (p == pattern.size() && !anchored_end) return true;
            if (p < pattern.size() && (pattern[p] == '*' || pattern[p] == value[v])) {
                if (pattern[p] == '*') {
                    star = p++;
                    retry_value = v;
                } else {
                    ++p;
                    ++v;
                }
            } else if (star != std::string_view::npos) {
                p = star + 1;
                v = ++retry_value;
            } else {
                return false;
            }
        }
        while (p < pattern.size() && pattern[p] == '*') ++p;
        return p == pattern.size() && (!anchored_end || v == value.size());
    }

    inline size_t specificity(std::string_view pattern) {
        return static_cast<size_t>(std::count_if(pattern.begin(), pattern.end(), [](char c) {
            return c != '*' && c != '$';
        }));
    }

    inline int hex_value(char c) {
        if (c >= '0' && c <= '9') return c - '0';
        if (c >= 'a' && c <= 'f') return c - 'a' + 10;
        if (c >= 'A' && c <= 'F') return c - 'A' + 10;
        return -1;
    }

    inline bool unreserved(unsigned char c) {
        return std::isalnum(c) || c == '-' || c == '.' || c == '_' || c == '~';
    }

    inline std::string normalize_robots_path(std::string_view input) {
        static constexpr char hex[] = "0123456789ABCDEF";
        std::string result;
        result.reserve(input.size());
        for (size_t i = 0; i < input.size(); ++i) {
            const unsigned char c = static_cast<unsigned char>(input[i]);
            if (c == '%' && i + 2 < input.size()) {
                const int hi = hex_value(input[i + 1]);
                const int lo = hex_value(input[i + 2]);
                if (hi >= 0 && lo >= 0) {
                    const unsigned char decoded = static_cast<unsigned char>((hi << 4) | lo);
                    if (unreserved(decoded)) result.push_back(static_cast<char>(decoded));
                    else {
                        result.push_back('%');
                        result.push_back(hex[hi]);
                        result.push_back(hex[lo]);
                    }
                    i += 2;
                    continue;
                }
            }
            if (c >= 0x80) {
                result.push_back('%');
                result.push_back(hex[c >> 4]);
                result.push_back(hex[c & 0x0F]);
            } else {
                result.push_back(static_cast<char>(c));
            }
        }
        return result;
    }

    inline std::string xml_decode(std::string_view value) {
        std::string decoded;
        decoded.reserve(value.size());
        for (size_t i = 0; i < value.size();) {
            if (value[i] != '&') {
                decoded.push_back(value[i++]);
                continue;
            }
            const size_t semicolon = value.find(';', i + 1);
            if (semicolon == std::string_view::npos || semicolon - i > 12) {
                decoded.push_back(value[i++]);
                continue;
            }
            const auto entity = value.substr(i + 1, semicolon - i - 1);
            if (entity == "amp") decoded.push_back('&');
            else if (entity == "lt") decoded.push_back('<');
            else if (entity == "gt") decoded.push_back('>');
            else if (entity == "quot") decoded.push_back('"');
            else if (entity == "apos") decoded.push_back('\'');
            else if (entity.size() > 1 && entity[0] == '#') {
                std::uint32_t codepoint = 0;
                size_t begin = 1;
                int base = 10;
                if (begin < entity.size() && (entity[begin] == 'x' || entity[begin] == 'X')) {
                    ++begin;
                    base = 16;
                }
                bool valid = begin < entity.size();
                for (size_t j = begin; valid && j < entity.size(); ++j) {
                    const unsigned char c = static_cast<unsigned char>(entity[j]);
                    int digit = c >= '0' && c <= '9' ? c - '0' :
                        (base == 16 && c >= 'a' && c <= 'f' ? c - 'a' + 10 :
                         (base == 16 && c >= 'A' && c <= 'F' ? c - 'A' + 10 : -1));
                    if (digit < 0 || digit >= base || codepoint > 0x10FFFF / base) valid = false;
                    else codepoint = codepoint * base + static_cast<std::uint32_t>(digit);
                }
                if (!valid || codepoint > 0x10FFFF || (codepoint >= 0xD800 && codepoint <= 0xDFFF)) {
                    decoded.append(value.substr(i, semicolon - i + 1));
                } else if (codepoint <= 0x7F) {
                    decoded.push_back(static_cast<char>(codepoint));
                } else if (codepoint <= 0x7FF) {
                    decoded.push_back(static_cast<char>(0xC0 | (codepoint >> 6)));
                    decoded.push_back(static_cast<char>(0x80 | (codepoint & 0x3F)));
                } else if (codepoint <= 0xFFFF) {
                    decoded.push_back(static_cast<char>(0xE0 | (codepoint >> 12)));
                    decoded.push_back(static_cast<char>(0x80 | ((codepoint >> 6) & 0x3F)));
                    decoded.push_back(static_cast<char>(0x80 | (codepoint & 0x3F)));
                } else {
                    decoded.push_back(static_cast<char>(0xF0 | (codepoint >> 18)));
                    decoded.push_back(static_cast<char>(0x80 | ((codepoint >> 12) & 0x3F)));
                    decoded.push_back(static_cast<char>(0x80 | ((codepoint >> 6) & 0x3F)));
                    decoded.push_back(static_cast<char>(0x80 | (codepoint & 0x3F)));
                }
                i = semicolon + 1;
                continue;
            }
            else {
                decoded.append(value.substr(i, semicolon - i + 1));
                i = semicolon + 1;
                continue;
            }
            i = semicolon + 1;
        }
        return trim(decoded);
    }

    inline std::string local_tag_name(std::string_view tag) {
        const size_t colon = tag.rfind(':');
        if (colon != std::string_view::npos) tag.remove_prefix(colon + 1);
        return lower(trim(tag));
    }

    inline bool gunzip_bounded(std::string& bytes, size_t limit) {
        if (bytes.size() < 2 || static_cast<unsigned char>(bytes[0]) != 0x1f ||
            static_cast<unsigned char>(bytes[1]) != 0x8b) return true;

        z_stream stream{};
        stream.next_in = reinterpret_cast<Bytef*>(bytes.data());
        stream.avail_in = static_cast<uInt>(bytes.size());
        if (inflateInit2(&stream, 16 + MAX_WBITS) != Z_OK) return false;

        std::string decompressed;
        decompressed.reserve(std::min(limit, bytes.size() * 4));
        char chunk[64 * 1024];
        int status = Z_OK;
        while (status == Z_OK) {
            stream.next_out = reinterpret_cast<Bytef*>(chunk);
            stream.avail_out = sizeof(chunk);
            status = inflate(&stream, Z_NO_FLUSH);
            const size_t produced = sizeof(chunk) - stream.avail_out;
            if (produced > limit - std::min(limit, decompressed.size())) {
                inflateEnd(&stream);
                return false;
            }
            decompressed.append(chunk, produced);
        }
        inflateEnd(&stream);
        if (status != Z_STREAM_END) return false;
        bytes = std::move(decompressed);
        return true;
    }
}

inline TextResponse fetch_text(const std::string& url, size_t max_bytes) {
    TextResponse response;
    CURL* easy = curl_easy_init();
    if (!easy) return response;

    detail::BoundedBody body{{}, max_bytes};
    curl_easy_setopt(easy, CURLOPT_URL, url.c_str());
    curl_easy_setopt(easy, CURLOPT_WRITEFUNCTION, detail::append_bounded);
    curl_easy_setopt(easy, CURLOPT_WRITEDATA, &body);
    curl_easy_setopt(easy, CURLOPT_FOLLOWLOCATION, 1L);
    curl_easy_setopt(easy, CURLOPT_MAXREDIRS, 5L);
    curl_easy_setopt(easy, CURLOPT_CONNECTTIMEOUT, 5L);
    curl_easy_setopt(easy, CURLOPT_TIMEOUT, 20L);
    curl_easy_setopt(easy, CURLOPT_NOSIGNAL, 1L);
    curl_easy_setopt(easy, CURLOPT_ACCEPT_ENCODING, "");
    curl_easy_setopt(easy, CURLOPT_USERAGENT, "CrawlerBot/0.1");

    const CURLcode result = curl_easy_perform(easy);
    curl_easy_getinfo(easy, CURLINFO_RESPONSE_CODE, &response.status);
    response.body = std::move(body.value);
    response.transport_ok = result == CURLE_OK && !body.exceeded &&
        detail::gunzip_bounded(response.body, max_bytes);
    curl_easy_cleanup(easy);
    return response;
}

struct Rule {
    bool allow = false;
    std::string pattern;
};

struct RobotsPolicy {
    bool deny_all = false;
    std::vector<Rule> rules;
    std::vector<std::string> sitemaps;

    bool allows(std::string_view path_and_query) const {
        if (deny_all) return false;
        size_t best_specificity = 0;
        bool matched = false;
        bool best_allows = true;
        for (const auto& rule : rules) {
            if (!detail::wildcard_match(rule.pattern, path_and_query)) continue;
            const size_t current = detail::specificity(rule.pattern);
            if (!matched || current > best_specificity ||
                (current == best_specificity && rule.allow)) {
                matched = true;
                best_specificity = current;
                best_allows = rule.allow;
            }
        }
        return !matched || best_allows;
    }
};

inline RobotsPolicy parse_robots(std::string_view contents,
                                 std::string_view product_token = "CrawlerBot") {
    struct Group {
        std::vector<std::string> agents;
        std::vector<Rule> rules;
    };

    std::vector<Group> groups;
    std::vector<std::string> sitemaps;
    size_t current_index = std::string::npos;
    size_t offset = 0;
    while (offset <= contents.size()) {
        const size_t end = contents.find('\n', offset);
        std::string line = detail::trim(contents.substr(
            offset, end == std::string_view::npos ? contents.size() - offset : end - offset));
        offset = end == std::string_view::npos ? contents.size() + 1 : end + 1;
        if (!line.empty() && line.back() == '\r') line.pop_back();
        const size_t comment = line.find('#');
        if (comment != std::string::npos) line.resize(comment);
        line = detail::trim(line);
        if (line.empty()) continue;

        const size_t colon = line.find(':');
        if (colon == std::string::npos) continue;
        const std::string name = detail::lower(detail::trim(std::string_view(line).substr(0, colon)));
        const std::string value = detail::trim(std::string_view(line).substr(colon + 1));

        if (name == "sitemap") {
            if (!value.empty()) sitemaps.push_back(value);
        } else if (name == "user-agent") {
            if (current_index == std::string::npos || !groups[current_index].rules.empty()) {
                groups.emplace_back();
                current_index = groups.size() - 1;
            }
            if (!value.empty()) groups[current_index].agents.push_back(detail::lower(value));
        } else if (current_index != std::string::npos &&
                   (name == "allow" || name == "disallow") && !value.empty()) {
            groups[current_index].rules.push_back(
                Rule{name == "allow", detail::normalize_robots_path(value)});
        }
    }

    const std::string wanted = detail::lower(std::string(product_token));
    bool has_exact_group = false;
    for (const auto& group : groups) {
        if (std::find(group.agents.begin(), group.agents.end(), wanted) != group.agents.end()) {
            has_exact_group = true;
            break;
        }
    }

    RobotsPolicy policy;
    policy.sitemaps = std::move(sitemaps);
    for (const auto& group : groups) {
        const bool applies = has_exact_group
            ? std::find(group.agents.begin(), group.agents.end(), wanted) != group.agents.end()
            : std::find(group.agents.begin(), group.agents.end(), "*") != group.agents.end();
        if (applies) policy.rules.insert(policy.rules.end(), group.rules.begin(), group.rules.end());
    }
    return policy;
}

class RobotsCache {
    struct Entry {
        bool ready = false;
        std::shared_ptr<const RobotsPolicy> policy;
        std::condition_variable ready_condition;
    };

public:
    std::shared_ptr<const RobotsPolicy> for_url(const std::string& url) {
        CURLU* parsed = curl_url();
        char* scheme = nullptr;
        char* host = nullptr;
        char* port = nullptr;
        if (!parsed || curl_url_set(parsed, CURLUPART_URL, url.c_str(), 0) != CURLUE_OK ||
            curl_url_get(parsed, CURLUPART_SCHEME, &scheme, 0) != CURLUE_OK ||
            curl_url_get(parsed, CURLUPART_HOST, &host, 0) != CURLUE_OK) {
            if (scheme) curl_free(scheme);
            if (host) curl_free(host);
            if (port) curl_free(port);
            if (parsed) curl_url_cleanup(parsed);
            auto invalid = std::make_shared<RobotsPolicy>();
            invalid->deny_all = true;
            return invalid;
        }
        curl_url_get(parsed, CURLUPART_PORT, &port, 0);
        std::string origin = detail::lower(scheme) + "://" + detail::lower(host);
        if (port) origin += ":" + std::string(port);
        const std::string robots_url = origin + "/robots.txt";
        curl_free(scheme);
        curl_free(host);
        if (port) curl_free(port);
        curl_url_cleanup(parsed);

        std::shared_ptr<Entry> entry;
        bool load = false;
        {
            std::unique_lock lock(mutex_);
            auto [it, inserted] = entries_.try_emplace(origin, std::make_shared<Entry>());
            entry = it->second;
            load = inserted;
            if (!load) {
                entry->ready_condition.wait(lock, [&] { return entry->ready; });
                return entry->policy;
            }
        }

        RobotsPolicy policy;
        const TextResponse response = fetch_text(robots_url, RobotsBodyLimit);
        if (response.status >= 200 && response.status < 300 && response.transport_ok) {
            policy = parse_robots(response.body);
        } else if (response.status >= 400 && response.status < 500) {
            // RFC 9309 permits access when robots.txt is unavailable (4xx).
        } else {
            // A network/server failure is unreachable; fail closed for this run.
            policy.deny_all = true;
        }

        {
            std::lock_guard lock(mutex_);
            entry->policy = std::make_shared<const RobotsPolicy>(std::move(policy));
            entry->ready = true;
        }
        entry->ready_condition.notify_all();
        return entry->policy;
    }

    bool is_allowed(const std::string& url) {
        CURLU* parsed = curl_url();
        char* path = nullptr;
        char* query = nullptr;
        if (!parsed || curl_url_set(parsed, CURLUPART_URL, url.c_str(), 0) != CURLUE_OK) {
            if (parsed) curl_url_cleanup(parsed);
            return false;
        }
        curl_url_get(parsed, CURLUPART_PATH, &path, 0);
        curl_url_get(parsed, CURLUPART_QUERY, &query, 0);
        std::string target = path ? path : "/";
        if (query) target += "?" + std::string(query);
        if (path) curl_free(path);
        if (query) curl_free(query);
        curl_url_cleanup(parsed);
        return for_url(url)->allows(detail::normalize_robots_path(target));
    }

private:
    std::mutex mutex_;
    std::unordered_map<std::string, std::shared_ptr<Entry>> entries_;
};

struct SitemapDocument {
    bool is_index = false;
    std::vector<std::string> locations;
};

inline SitemapDocument parse_sitemap(std::string_view xml) {
    SitemapDocument document;
    const std::string trimmed = detail::trim(xml);
    if (trimmed.empty()) return document;
    if (trimmed.front() != '<') {
        size_t offset = 0;
        while (offset < trimmed.size()) {
            const size_t end = trimmed.find('\n', offset);
            const size_t length = end == std::string::npos ? trimmed.size() - offset : end - offset;
            const std::string line = detail::trim(std::string_view(trimmed).substr(offset, length));
            if (!line.empty() && line[0] != '#') document.locations.push_back(line);
            if (end == std::string::npos) break;
            offset = end + 1;
        }
        return document;
    }

    bool root_seen = false;
    size_t position = 0;
    while ((position = xml.find('<', position)) != std::string_view::npos) {
        if (position + 1 >= xml.size()) break;
        if (xml[position + 1] == '?' || xml[position + 1] == '!' || xml[position + 1] == '/') {
            position += 2;
            continue;
        }
        size_t name_end = position + 1;
        while (name_end < xml.size() && !std::isspace(static_cast<unsigned char>(xml[name_end])) &&
               xml[name_end] != '>' && xml[name_end] != '/') ++name_end;
        const std::string full_name(xml.substr(position + 1, name_end - position - 1));
        const std::string name = detail::local_tag_name(full_name);
        const size_t tag_end = xml.find('>', name_end);
        if (tag_end == std::string_view::npos) break;
        if (!root_seen) {
            root_seen = true;
            document.is_index = name == "sitemapindex";
        }
        const bool atom_link = name == "link";
        if (name != "loc" && !atom_link) {
            position = tag_end + 1;
            continue;
        }

        if (atom_link) {
            std::string_view attributes = xml.substr(name_end, tag_end - name_end);
            auto attribute = [&](std::string_view key) -> std::string {
                size_t at = attributes.find(key);
                while (at != std::string_view::npos) {
                    const bool left_boundary = at == 0 || std::isspace(static_cast<unsigned char>(attributes[at - 1]));
                    size_t cursor = at + key.size();
                    while (cursor < attributes.size() && std::isspace(static_cast<unsigned char>(attributes[cursor]))) ++cursor;
                    if (left_boundary && cursor < attributes.size() && attributes[cursor] == '=') {
                        ++cursor;
                        while (cursor < attributes.size() && std::isspace(static_cast<unsigned char>(attributes[cursor]))) ++cursor;
                        if (cursor < attributes.size() && (attributes[cursor] == '\'' || attributes[cursor] == '"')) {
                            const char quote = attributes[cursor++];
                            const size_t end = attributes.find(quote, cursor);
                            if (end != std::string_view::npos) return detail::xml_decode(attributes.substr(cursor, end - cursor));
                        }
                    }
                    at = attributes.find(key, at + 1);
                }
                return {};
            };
            std::string rel = detail::lower(attribute("rel"));
            if (rel != "self" && rel != "hub") {
                std::string href = attribute("href");
                if (!href.empty()) document.locations.push_back(std::move(href));
            }
            position = tag_end + 1;
            continue;
        }

        const std::string close_tag = "</" + full_name + ">";
        const size_t close = xml.find(close_tag, tag_end + 1);
        if (close == std::string_view::npos) {
            position = tag_end + 1;
            continue;
        }
        const std::string location = detail::xml_decode(xml.substr(tag_end + 1, close - tag_end - 1));
        if (!location.empty()) document.locations.push_back(location);
        position = close + close_tag.size();
    }
    return document;
}

} // namespace discovery
