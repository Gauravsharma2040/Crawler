#pragma once
#include "discovery/url_source.hpp"
#include "net/multi_http_client.hpp"
#include "url_discovery.hpp"
#include <algorithm>
#include <string>
#include <vector>

namespace discovery {

// Fetches /sitemap.xml for many origins in parallel (CURLM) to flood the frontier fast.
class SitemapBootstrapSource final : public UrlSource {
public:
    SitemapBootstrapSource(std::vector<std::string> sitemap_urls, int max_parallel)
        : sitemap_urls_(std::move(sitemap_urls)), max_parallel_(std::max(1, max_parallel)) {}

    void emit(const std::function<void(UrlProvenance)>& sink) override {
        if (sitemap_urls_.empty()) return;

        net::MultiHttpClient client(max_parallel_);
        const std::vector<net::FetchResult> results = client.fetch_batch(sitemap_urls_);

        constexpr std::size_t max_entries_per_doc = 50000;
        for (const auto& response : results) {
            if (!response.success || response.body.empty()) continue;
            auto document = parse_sitemap(response.body);
            if (document.locations.size() > max_entries_per_doc) {
                document.locations.resize(max_entries_per_doc);
            }
            for (const auto& location : document.locations) {
                if (document.is_index) {
                    sink(UrlProvenance{location, "sitemap-index", 0});
                } else {
                    sink(UrlProvenance{location, "sitemap-bootstrap", 0});
                }
            }
        }
    }

private:
    std::vector<std::string> sitemap_urls_;
    int max_parallel_;
};

} // namespace discovery