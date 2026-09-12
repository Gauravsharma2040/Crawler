#pragma once
#include <array>
#include <string>
#include <vector>
#include <string_view>
#include <algorithm>
#include <cctype>

namespace scraper {

class Parser {
public:
    struct ParseResult {
        std::vector<std::string> links;
        int keyword_score;
    };

    // Returns false for known non-HTML binary/static assets — avoids wasting
    // connections on fonts, images, stylesheets and scripts.
    static bool should_crawl(std::string_view url) {
        if (url.empty()) return false;

        static constexpr std::array<std::string_view, 18> skip_exts = {{
            ".css", ".js",   ".png",  ".jpg", ".jpeg", ".gif",
            ".svg", ".ico",  ".woff", ".woff2", ".ttf", ".eot",
            ".pdf", ".zip",  ".mp4",  ".webp", ".xml", ".json"
        }};

        // Strip query string for extension check
        auto q = url.rfind('?');
        auto fragment = (q != std::string_view::npos) ? url.substr(0, q) : url;

        for (auto& ext : skip_exts) {
            if (fragment.size() >= ext.size() &&
                fragment.substr(fragment.size() - ext.size()) == ext)
                return false;
        }

        // Skip CDN/static subdomains
        if (url.find("cdn.") != std::string_view::npos ||
            url.find("static.") != std::string_view::npos ||
            url.find("assets.") != std::string_view::npos)
            return false;

        return true;
    }

    // Extract links and calculate keyword score using zero-allocation string_view scanning
    static ParseResult parse(std::string_view html, const std::vector<std::string>& keywords) {
        ParseResult result;
        result.keyword_score = 0;

        // 1. Keyword score: simple substring match.
        //    A more advanced version could use SIMD or Aho-Corasick.
        for (const auto& keyword : keywords) {
            size_t pos = 0;
            while ((pos = html.find(keyword, pos)) != std::string_view::npos) {
                result.keyword_score++;
                pos += keyword.length();
            }
        }

        // 2. Extract links (<a href="...">), filtered by should_crawl()
        size_t pos = 0;
        const std::string_view href_tag = "href=\"";
        while ((pos = html.find(href_tag, pos)) != std::string_view::npos) {
            pos += href_tag.length();
            size_t end_pos = html.find('\"', pos);
            if (end_pos != std::string_view::npos) {
                std::string_view link = html.substr(pos, end_pos - pos);
                if (link.length() > 0 &&
                    link[0] != '#' &&
                    !link.starts_with("javascript:") &&
                    !link.starts_with("mailto:") &&
                    should_crawl(link)) {
                    result.links.emplace_back(link);
                }
                pos = end_pos + 1;
            }
        }

        return result;
    }
};

} // namespace scraper
