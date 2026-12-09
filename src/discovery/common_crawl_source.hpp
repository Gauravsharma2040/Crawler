#pragma once
#include "discovery/url_source.hpp"
#include <cstddef>
#include <string>

namespace discovery {

// High-volume URL generator backed by the open Common Crawl CDX index (HTTP JSON lines).
// See https://index.commoncrawl.org/ — no proprietary API key required.
class CommonCrawlUrlSource final : public UrlSource {
public:
    CommonCrawlUrlSource(std::string index_id, std::string url_pattern, std::size_t limit,
                         std::size_t page_size);

    void emit(const std::function<void(UrlProvenance)>& sink) override;

    static std::string resolve_latest_index_id();

private:
    std::string index_id_;
    std::string url_pattern_;
    std::size_t limit_;
    std::size_t page_size_;
};

} // namespace discovery