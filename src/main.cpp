#include <iostream>
#include <string>
#include <vector>
#include <atomic>
#include <chrono>
#include <sstream>
#include <algorithm>
#include <optional>
#include <curl/curl.h>
#include "core/lock_free_queue.hpp"
#include "core/sharded_set.hpp"
#include "net/multi_http_client.hpp"
#include "scraper/parser.hpp"

// ---------------------------------------------------------------------------
// Config
// ---------------------------------------------------------------------------
struct Config {
    std::vector<std::string> keywords;
    std::vector<std::string> seed_urls;  // explicit seeds via --seed
    int max_fetches  = 50;
    int threads      = 16;
    int batch_size   = 32;  // concurrent connections per thread
    int shard_id     = 0;
    int total_shards = 1;
};

Config parse_args(int argc, char* argv[]) {
    Config cfg;
    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        auto next = [&]() -> std::string { return (i + 1 < argc) ? argv[++i] : ""; };

        if      (arg == "--keywords")     { std::stringstream ss(next()); std::string t; while (std::getline(ss, t, ',')) cfg.keywords.push_back(t); }
        else if (arg == "--seed")         { std::stringstream ss(next()); std::string t; while (std::getline(ss, t, ',')) cfg.seed_urls.push_back(t); }
        else if (arg == "--max-fetches")  { cfg.max_fetches  = std::stoi(next()); }
        else if (arg == "--threads")      { cfg.threads      = std::stoi(next()); }
        else if (arg == "--batch-size")   { cfg.batch_size   = std::stoi(next()); }
        else if (arg == "--shard-id")     { cfg.shard_id     = std::stoi(next()); }
        else if (arg == "--total-shards") { cfg.total_shards = std::stoi(next()); }
    }
    return cfg;
}

// ---------------------------------------------------------------------------
// Shared state
// ---------------------------------------------------------------------------
core::RingBufferQueue<std::string> url_queue;
core::ShardedSet<std::string>      seen_urls;
std::atomic<int>                   urls_fetched{0};

// ---------------------------------------------------------------------------
// URL helpers
// ---------------------------------------------------------------------------
std::string extract_domain(const std::string& url) {
    size_t s = url.find("://");
    if (s != std::string::npos) s += 3; else s = 0;
    size_t e = url.find('/', s);
    return url.substr(s, e - s);
}

std::string resolve_url(const std::string& base, const std::string& link) {
    if (base.empty() || link.empty()) return {};

    // Let libcurl resolve RFC-style relative references. This keeps the HTML
    // scanner lightweight while handling paths, ../ segments, query-only URLs,
    // protocol-relative URLs, and fragments correctly.
    CURLU* url = curl_url();
    char* absolute = nullptr;
    char* scheme = nullptr;
    std::string result;

    const bool resolved = url &&
        curl_url_set(url, CURLUPART_URL, base.c_str(), 0) == CURLUE_OK &&
        curl_url_set(url, CURLUPART_URL, link.c_str(), 0) == CURLUE_OK &&
        curl_url_set(url, CURLUPART_FRAGMENT, nullptr, 0) == CURLUE_OK &&
        curl_url_get(url, CURLUPART_SCHEME, &scheme, 0) == CURLUE_OK &&
        curl_url_get(url, CURLUPART_URL, &absolute, 0) == CURLUE_OK;

    if (resolved && scheme &&
        (std::string_view{scheme} == "http" || std::string_view{scheme} == "https")) {
        result = absolute;
    }

    if (absolute) curl_free(absolute);
    if (scheme) curl_free(scheme);
    if (url) curl_url_cleanup(url);
    return result;
}

void try_enqueue(const std::string& url, const Config& cfg, int priority) {
    if (url.empty() || url.length() > 2048) return;
    if (!scraper::Parser::should_crawl(url)) return;

    // Shard check
    if (cfg.total_shards > 1) {
        std::string dom = extract_domain(url);
        size_t h = std::hash<std::string>{}(dom);
        if ((h % cfg.total_shards) != (size_t)cfg.shard_id) return;
    }

    if (seen_urls.insert(url)) {
        url_queue.push(url);
    }
}

// ---------------------------------------------------------------------------
// main
// ---------------------------------------------------------------------------
int main(int argc, char* argv[]) {
    curl_global_init(CURL_GLOBAL_DEFAULT);

    Config cfg = parse_args(argc, argv);

    if (cfg.keywords.empty() && cfg.seed_urls.empty()) {
        std::cerr << "Usage: " << argv[0]
                  << " --keywords <kw1,kw2> [--seed <url1,url2>]"
                  << " [--threads 16] [--batch-size 32]"
                  << " [--max-fetches 50] [--shard-id 0] [--total-shards 1]\n";
        curl_global_cleanup();
        return 1;
    }

    std::cerr << "[INFO] Shard " << cfg.shard_id << "/" << cfg.total_shards
              << " | connection-slots=" << (cfg.threads * cfg.batch_size)
              << " | max=" << cfg.max_fetches
              << " | concurrent_connections=" << (cfg.threads * cfg.batch_size) << "\n";

    // Seed from explicit --seed URLs first
    for (const auto& s : cfg.seed_urls) {
        if (seen_urls.insert(s)) url_queue.push(s);
    }

    // Generate keyword-based search URLs
    if (!cfg.keywords.empty()) {
        std::vector<std::string> kw = cfg.keywords;
        std::sort(kw.begin(), kw.end());
        do {
            std::string q = "https://html.duckduckgo.com/html/?q=";
            for (size_t i = 0; i < kw.size(); ++i) { q += kw[i]; if (i < kw.size()-1) q += "+"; }
            if (seen_urls.insert(q)) url_queue.push(q);
        } while (std::next_permutation(kw.begin(), kw.end()));
    }

    auto t0 = std::chrono::high_resolution_clock::now();

    const int connection_slots = std::max(1, cfg.threads * cfg.batch_size);
    net::MultiHttpClient client(connection_slots);

    auto next_url = [&]() -> std::optional<std::string> {
        if (urls_fetched.load(std::memory_order_relaxed) >= cfg.max_fetches) return std::nullopt;
        std::string url;
        if (!url_queue.pop(url)) return std::nullopt;
        return url;
    };

    const auto stats = client.fetch_stream(next_url, [&](net::FetchResult&& res) {
        if (urls_fetched.load(std::memory_order_relaxed) >= cfg.max_fetches) return;

        if (!res.success) {
            std::cerr << "[SKIP] " << res.url << " — " << res.error << "\n";
            return;
        }

        auto parsed = scraper::Parser::parse(res.body, cfg.keywords);
        std::cout << "{\"url\":\"" << res.url
                  << "\",\"status\":" << res.status_code
                  << ",\"score\":"   << parsed.keyword_score
                  << ",\"links\":"   << parsed.links.size()
                  << ",\"shard\":"   << cfg.shard_id
                  << "}\n";
        urls_fetched.fetch_add(1, std::memory_order_relaxed);

        for (const auto& link : parsed.links) {
            try_enqueue(resolve_url(res.url, link), cfg, parsed.keyword_score);
        }
    });

    auto elapsed = std::chrono::duration<double>(
        std::chrono::high_resolution_clock::now() - t0).count();

    std::cerr << "[INFO] Fetched " << urls_fetched.load()
              << " URLs in " << elapsed << "s"
              << " (" << (int)(urls_fetched.load() / elapsed) << " RPS)"
              << " | max_in_flight=" << stats.max_in_flight
              << " | transfers_started=" << stats.transfers_started << "\n";

    curl_global_cleanup();
    return 0;
}
