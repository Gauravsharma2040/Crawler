#pragma once
#include "discovery/common_crawl_source.hpp"
#include "discovery/path_wordlist_source.hpp"
#include "discovery/search_query_source.hpp"
#include "discovery/sitemap_bootstrap_source.hpp"
#include "discovery/streaming_file_source.hpp"
#include "discovery/url_source.hpp"
#include <functional>
#include <memory>
#include <string>
#include <thread>
#include <vector>

namespace discovery {

struct UrlGeneratorOptions {
    std::vector<std::string> seed_urls;
    std::string seed_file;
    std::vector<std::string> keywords;
    bool enable_search_seeds = false;
    int seed_max_keywords = 3;
    std::size_t seed_query_limit = 10000;

    bool enable_sitemap_bootstrap = true;
    int sitemap_bootstrap_parallel = 32;

    std::string cc_index;          // empty disables; "auto" picks latest
    std::string cc_url_pattern;    // e.g. example.com/*
    std::size_t cc_limit = 50000;
    std::size_t cc_page_size = 2000;

    std::string path_wordlist;
    std::size_t path_wordlist_limit = 100000;
    std::vector<std::string> path_origins;
};

class UrlGeneratorPipeline {
public:
    using Sink = std::function<void(const UrlProvenance&)>;

    void configure(UrlGeneratorOptions options);
    void start(Sink sink);
    void join();

    [[nodiscard]] bool common_crawl_enabled() const noexcept { return cc_enabled_; }

private:
    void run_blocking(Sink sink);
    void run_common_crawl(Sink sink);

    UrlGeneratorOptions options_;
    std::vector<std::unique_ptr<UrlSource>> blocking_sources_;
    std::thread cc_thread_;
    std::thread blocking_thread_;
    bool cc_enabled_ = false;
};

inline void UrlGeneratorPipeline::configure(UrlGeneratorOptions options) {
    options_ = std::move(options);
    blocking_sources_.clear();

    if (!options_.seed_urls.empty()) {
        blocking_sources_.push_back(std::make_unique<SeedListSource>(options_.seed_urls));
    }
    if (!options_.seed_file.empty()) {
        blocking_sources_.push_back(
            std::make_unique<StreamingFileUrlSource>(options_.seed_file, "seed-file"));
    }
    if (options_.enable_search_seeds && !options_.keywords.empty()) {
        blocking_sources_.push_back(std::make_unique<SearchQueryUrlSource>(
            options_.keywords, options_.seed_max_keywords, options_.seed_query_limit));
    }
    if (options_.enable_sitemap_bootstrap && !options_.seed_urls.empty()) {
        std::vector<std::string> sitemap_urls;
        sitemap_urls.reserve(options_.seed_urls.size());
        for (const auto& seed : options_.seed_urls) {
            std::string host = seed;
            const std::size_t scheme = host.find("://");
            if (scheme != std::string::npos) host = host.substr(scheme + 3);
            const std::size_t slash = host.find('/');
            if (slash != std::string::npos) host.resize(slash);
            if (!host.empty()) sitemap_urls.push_back("https://" + host + "/sitemap.xml");
        }
        blocking_sources_.push_back(std::make_unique<SitemapBootstrapSource>(
            std::move(sitemap_urls), options_.sitemap_bootstrap_parallel));
    }
    if (!options_.path_wordlist.empty() && !options_.path_origins.empty()) {
        blocking_sources_.push_back(std::make_unique<PathWordlistUrlSource>(
            options_.path_origins, options_.path_wordlist, options_.path_wordlist_limit));
    }

    cc_enabled_ = !options_.cc_index.empty() && !options_.cc_url_pattern.empty();
}

inline void UrlGeneratorPipeline::start(Sink sink) {
    blocking_thread_ = std::thread([this, sink] { run_blocking(sink); });
    if (cc_enabled_) cc_thread_ = std::thread([this, sink] { run_common_crawl(sink); });
}

inline void UrlGeneratorPipeline::join() {
    if (blocking_thread_.joinable()) blocking_thread_.join();
    if (cc_thread_.joinable()) cc_thread_.join();
}

inline void UrlGeneratorPipeline::run_blocking(Sink sink) {
    for (auto& source : blocking_sources_) {
        source->emit([&](const UrlProvenance& item) { sink(item); });
    }
}

inline void UrlGeneratorPipeline::run_common_crawl(Sink sink) {
    std::string index_id = options_.cc_index;
    if (index_id == "auto") index_id = CommonCrawlUrlSource::resolve_latest_index_id();
    if (index_id.empty()) return;
    CommonCrawlUrlSource source(index_id, options_.cc_url_pattern, options_.cc_limit,
                                options_.cc_page_size);
    source.emit([&](const UrlProvenance& item) { sink(item); });
}

} // namespace discovery