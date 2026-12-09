#pragma once
#include "discovery/url_source.hpp"
#include <cctype>
#include <functional>
#include <iomanip>
#include <memory>
#include <numeric>
#include <sstream>
#include <string>
#include <string_view>
#include <vector>

namespace discovery {

inline std::string url_encode_query(const std::string& text) {
    std::ostringstream encoded;
    encoded << std::uppercase << std::hex;
    for (unsigned char c : text) {
        if (std::isalnum(c) || c == '-' || c == '_' || c == '.' || c == '~') {
            encoded << static_cast<char>(c);
        } else if (c == ' ') {
            encoded << '+';
        } else {
            encoded << '%' << std::setw(2) << std::setfill('0')
                    << static_cast<int>(c) << std::setfill(' ');
        }
    }
    return encoded.str();
}

// Opt-in search-engine query URLs (combinations, not permutations).
class SearchQueryUrlSource final : public UrlSource {
public:
    SearchQueryUrlSource(std::vector<std::string> keywords, int max_keyword_count,
                         std::size_t query_limit)
        : keywords_(std::move(keywords)),
          max_keyword_count_(max_keyword_count > 0 ? max_keyword_count : 1),
          query_limit_(query_limit) {}

    void emit(const std::function<void(UrlProvenance)>& sink) override {
        static constexpr std::string_view search_prefixes[] = {
            "https://html.duckduckgo.com/html/?q=",
            "https://www.google.com/search?q=",
            "https://www.bing.com/search?q=",
            "https://search.yahoo.com/search?p=",
            "https://www.startpage.com/sp/search?query=",
        };

        std::size_t generated = 0;
        const std::size_t max_keywords = std::min(
            keywords_.size(), static_cast<std::size_t>(max_keyword_count_));

        for (std::size_t count = 1; count <= max_keywords && generated < query_limit_; ++count) {
            std::vector<std::size_t> indices(count);
            std::iota(indices.begin(), indices.end(), 0);

            while (generated < query_limit_) {
                std::string query;
                for (std::size_t i = 0; i < indices.size(); ++i) {
                    if (i != 0) query += ' ';
                    query += keywords_[indices[i]];
                }

                const std::string encoded_query = url_encode_query(query);
                for (const auto prefix : search_prefixes) {
                    if (generated >= query_limit_) break;
                    sink(UrlProvenance{std::string(prefix) + encoded_query, "search-query", 0});
                    ++generated;
                }

                bool has_next = false;
                for (std::size_t position = count; position > 0;) {
                    --position;
                    const std::size_t largest_at_position = keywords_.size() - count + position;
                    if (indices[position] < largest_at_position) {
                        ++indices[position];
                        for (std::size_t j = position + 1; j < count; ++j) {
                            indices[j] = indices[j - 1] + 1;
                        }
                        has_next = true;
                        break;
                    }
                }
                if (!has_next) break;
            }
        }
    }

private:
    std::vector<std::string> keywords_;
    int max_keyword_count_;
    std::size_t query_limit_;
};

class CompositeUrlSource final : public UrlSource {
public:
    void add(std::unique_ptr<UrlSource> source) { sources_.push_back(std::move(source)); }

    void emit(const std::function<void(UrlProvenance)>& sink) override {
        for (auto& source : sources_) source->emit(sink);
    }

private:
    std::vector<std::unique_ptr<UrlSource>> sources_;
};

} // namespace discovery