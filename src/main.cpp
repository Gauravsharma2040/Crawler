#include <iostream>
#include <string>
#include <vector>
#include <atomic>
#include <chrono>
#include <cctype>
#include <cstddef>
#include <cstdint>
#include <fstream>
#include <iomanip>
#include <memory>
#include <mutex>
#include <sstream>
#include <algorithm>
#include <optional>
#include <string_view>
#include <thread>
#include <curl/curl.h>
#include "core/lock_free_queue.hpp"
#include "core/sharded_set.hpp"
#include "core/stable_hash.hpp"
#include "discovery/url_generator_pipeline.hpp"
#include "frontier/frontier_scheduler.hpp"
#include "frontier/host_governor.hpp"
#include "frontier/local_node_frontier.hpp"
#include "frontier/ownership_router.hpp"
#include "frontier/task_store.hpp"
#include "coordination/cluster_coordinator.hpp"
#include "coordination/etcd_peer_directory.hpp"
#include "coordination/fixed_peer_directory.hpp"
#include "coordination/instance_identity.hpp"
#include "coordination/peer_directory.hpp"
#include "output/async_jsonl_sink.hpp"
#include "output/async_log_sink.hpp"
#include "output/json_escape.hpp"
#if defined(CRAWLER_HAS_REDIS)
#include "frontier/redis_frontier_drainer.hpp"
#include "frontier/redis_lease_reaper.hpp"
#include "frontier/redis_task_store.hpp"
#endif
#include "metrics/crawl_metrics.hpp"
#include "metrics/stream_reporter.hpp"
#if defined(CRAWLER_HAS_SQLITE)
#include "frontier/sqlite_task_journal.hpp"
#endif
#include "net/multi_http_client.hpp"
#include "scraper/parser.hpp"
#include "url_discovery.hpp"

// ---------------------------------------------------------------------------
// Config
// ---------------------------------------------------------------------------
struct Config {
    std::vector<std::string> keywords;
    std::vector<std::string> seed_urls;  // explicit seeds via --seed
    std::string seed_file;
    int max_fetches  = 50;
    int threads      = 16;
    int nodes        = 1;   // logical crawl nodes simulated in this process
    int batch_size   = 32;  // concurrent connections per thread
    int shard_id     = 0;
    int total_shards = 1;
    int seed_max_keywords = 3;     // generate 1-, 2-, ... N-keyword queries
    size_t seed_query_limit = 10000; // across all search engines
    size_t url_discovery_limit = 100000;
    size_t sitemap_document_limit = 10000;
    bool enable_search_seed_source = false;
    int host_max_inflight = 4;
    int host_interval_ms = 0;
    std::string redis_url;
    std::string node_id;
    std::string member_file;
    std::string etcd_endpoints;
    std::string etcd_membership_key = "crawl/membership";
    std::string state_db;
    int redis_lease_sec = 60;
    int metrics_interval_ms = 2000;
    std::string cc_index;
    std::string cc_url_pattern;
    std::size_t cc_limit = 50000;
    std::size_t cc_page_size = 2000;
    std::string path_wordlist;
    std::size_t path_wordlist_limit = 100000;
    bool enable_sitemap_bootstrap = true;
    int sitemap_bootstrap_parallel = 32;
    bool cluster_mode = false;
};

constexpr size_t NodeQueueCapacity = frontier::DefaultNodeQueueCapacity;

struct SitemapWork {
    std::string url;
};

struct ParseJob {
    net::FetchResult result;
    int node_id = 0;
};

constexpr size_t ParseQueueCapacity = 4096;

Config parse_args(int argc, char* argv[]) {
    Config cfg;
    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        auto next = [&]() -> std::string { return (i + 1 < argc) ? argv[++i] : ""; };

        if      (arg == "--keywords")     { std::stringstream ss(next()); std::string t; while (std::getline(ss, t, ',')) cfg.keywords.push_back(t); }
        else if (arg == "--seed")         { std::stringstream ss(next()); std::string t; while (std::getline(ss, t, ',')) cfg.seed_urls.push_back(t); }
        else if (arg == "--seed-file")    { cfg.seed_file = next(); }
        else if (arg == "--max-fetches")  { cfg.max_fetches  = std::stoi(next()); }
        else if (arg == "--threads")      { cfg.threads      = std::stoi(next()); }
        else if (arg == "--nodes")        { cfg.nodes        = std::stoi(next()); }
        else if (arg == "--batch-size")   { cfg.batch_size   = std::stoi(next()); }
        else if (arg == "--shard-id")     { cfg.shard_id     = std::stoi(next()); }
        else if (arg == "--total-shards") { cfg.total_shards = std::stoi(next()); }
        else if (arg == "--seed-max-keywords") { cfg.seed_max_keywords = std::stoi(next()); }
        else if (arg == "--seed-query-limit")  { cfg.seed_query_limit = std::stoull(next()); }
        else if (arg == "--url-limit") { cfg.url_discovery_limit = std::stoull(next()); }
        else if (arg == "--sitemap-limit") { cfg.sitemap_document_limit = std::stoull(next()); }
        else if (arg == "--search-seeds") { cfg.enable_search_seed_source = true; }
        else if (arg == "--host-max-inflight") { cfg.host_max_inflight = std::stoi(next()); }
        else if (arg == "--host-interval-ms") { cfg.host_interval_ms = std::stoi(next()); }
        else if (arg == "--redis-url") { cfg.redis_url = next(); }
        else if (arg == "--node-id") { cfg.node_id = next(); }
        else if (arg == "--member-file") { cfg.member_file = next(); }
        else if (arg == "--etcd-endpoints") { cfg.etcd_endpoints = next(); }
        else if (arg == "--etcd-membership-key") { cfg.etcd_membership_key = next(); }
        else if (arg == "--state-db") { cfg.state_db = next(); }
        else if (arg == "--redis-lease-sec") { cfg.redis_lease_sec = std::stoi(next()); }
        else if (arg == "--metrics-interval-ms") { cfg.metrics_interval_ms = std::stoi(next()); }
        else if (arg == "--cc-index") { cfg.cc_index = next(); }
        else if (arg == "--cc-pattern") { cfg.cc_url_pattern = next(); }
        else if (arg == "--cc-limit") { cfg.cc_limit = std::stoull(next()); }
        else if (arg == "--cc-page-size") { cfg.cc_page_size = std::stoull(next()); }
        else if (arg == "--path-wordlist") { cfg.path_wordlist = next(); }
        else if (arg == "--path-wordlist-limit") { cfg.path_wordlist_limit = std::stoull(next()); }
        else if (arg == "--no-sitemap-bootstrap") { cfg.enable_sitemap_bootstrap = false; }
        else if (arg == "--sitemap-bootstrap-parallel") {
            cfg.sitemap_bootstrap_parallel = std::stoi(next());
        }
        else if (arg == "--cluster") { cfg.cluster_mode = true; }
    }
    if (cfg.cluster_mode && cfg.redis_url.empty()) {
        std::cerr << "[ERROR] --cluster requires --redis-url (shared durable frontier).\n";
        std::exit(2);
    }
    if (cfg.cluster_mode && cfg.member_file.empty() && cfg.etcd_endpoints.empty()) {
        std::cerr << "[ERROR] --cluster requires --member-file or --etcd-endpoints.\n";
        std::exit(2);
    }
    cfg.redis_lease_sec = std::max(5, cfg.redis_lease_sec);
    cfg.host_max_inflight = std::max(1, cfg.host_max_inflight);
    cfg.host_interval_ms = std::max(0, cfg.host_interval_ms);
    cfg.threads = std::max(1, cfg.threads);
    cfg.nodes = std::clamp(cfg.nodes, 1, cfg.threads);
    cfg.batch_size = std::max(1, cfg.batch_size);
    cfg.max_fetches = std::max(0, cfg.max_fetches);
    cfg.seed_max_keywords = std::max(1, cfg.seed_max_keywords);
    cfg.total_shards = std::max(1, cfg.total_shards);
    cfg.shard_id = std::clamp(cfg.shard_id, 0, cfg.total_shards - 1);
    return cfg;
}

// ---------------------------------------------------------------------------
// Shared state
// ---------------------------------------------------------------------------
core::RingBufferQueue<std::string, NodeQueueCapacity> candidate_queue;
core::RingBufferQueue<SitemapWork, NodeQueueCapacity> sitemap_queue;
core::RingBufferQueue<ParseJob, ParseQueueCapacity> parse_queue;
core::ShardedSet<std::string> candidate_seen;
core::ShardedSet<std::string> sitemap_seen;
core::ShardedSet<std::string> sitemap_host_checked;
std::atomic<int>                   transfers_started{0};
std::atomic<int>                   urls_fetched{0};
std::atomic<int>                   pending_urls{0};
std::atomic<int>                   pending_candidates{0};
std::atomic<int>                   pending_sitemaps{0};
std::atomic<int>                   pending_parse{0};
std::atomic<size_t>                discovered_url_count{0};
std::atomic<size_t>                sitemap_document_count{0};
std::atomic<bool>                  seed_generation_done{false};
discovery::RobotsCache             robots_cache;

// ---------------------------------------------------------------------------
// URL helpers
// ---------------------------------------------------------------------------
std::string site_key_for(const std::string& url) {
    CURLU* parsed = curl_url();
    char* host_part = nullptr;
    if (!parsed || curl_url_set(parsed, CURLUPART_URL, url.c_str(), 0) != CURLUE_OK ||
        curl_url_get(parsed, CURLUPART_HOST, &host_part, 0) != CURLUE_OK) {
        if (host_part) curl_free(host_part);
        if (parsed) curl_url_cleanup(parsed);
        return {};
    }
    std::string host = host_part;
    curl_free(host_part);
    curl_url_cleanup(parsed);
    std::transform(host.begin(), host.end(), host.begin(), [](unsigned char c) {
        return static_cast<char>(std::tolower(c));
    });
    while (!host.empty() && host.back() == '.') host.pop_back();
    return host;
}

std::string canonicalize_url(const std::string& input) {
    CURLU* parsed = curl_url();
    if (!parsed || curl_url_set(parsed, CURLUPART_URL, input.c_str(), 0) != CURLUE_OK) {
        if (parsed) curl_url_cleanup(parsed);
        return {};
    }

    char* scheme = nullptr;
    char* host = nullptr;
    char* absolute = nullptr;
    bool valid = curl_url_get(parsed, CURLUPART_SCHEME, &scheme, 0) == CURLUE_OK &&
        curl_url_get(parsed, CURLUPART_HOST, &host, 0) == CURLUE_OK;
    if (valid) {
        std::string normalized_scheme = scheme;
        std::transform(normalized_scheme.begin(), normalized_scheme.end(), normalized_scheme.begin(),
                       [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
        valid = normalized_scheme == "http" || normalized_scheme == "https";
        if (valid) curl_url_set(parsed, CURLUPART_SCHEME, normalized_scheme.c_str(), 0);
        std::string normalized_host = host;
        std::transform(normalized_host.begin(), normalized_host.end(), normalized_host.begin(),
                       [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
        if (valid) curl_url_set(parsed, CURLUPART_HOST, normalized_host.c_str(), 0);
        curl_url_set(parsed, CURLUPART_FRAGMENT, nullptr, 0);
    }
    if (valid) valid = curl_url_get(parsed, CURLUPART_URL, &absolute, CURLU_NO_DEFAULT_PORT) == CURLUE_OK;

    std::string result = valid && absolute ? absolute : std::string{};
    if (scheme) curl_free(scheme);
    if (host) curl_free(host);
    if (absolute) curl_free(absolute);
    curl_url_cleanup(parsed);
    return result;
}

std::string robots_target(const std::string& url) {
    CURLU* parsed = curl_url();
    char* path = nullptr;
    char* query = nullptr;
    if (!parsed || curl_url_set(parsed, CURLUPART_URL, url.c_str(), 0) != CURLUE_OK) {
        if (parsed) curl_url_cleanup(parsed);
        return {};
    }
    curl_url_get(parsed, CURLUPART_PATH, &path, 0);
    curl_url_get(parsed, CURLUPART_QUERY, &query, 0);
    std::string target = path ? path : "/";
    if (query) target += "?" + std::string(query);
    if (path) curl_free(path);
    if (query) curl_free(query);
    curl_url_cleanup(parsed);
    return discovery::detail::normalize_robots_path(target);
}

std::string origin_for_url(const std::string& url) {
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
        return {};
    }
    curl_url_get(parsed, CURLUPART_PORT, &port, 0);
    std::string origin = scheme;
    std::transform(origin.begin(), origin.end(), origin.begin(), [](unsigned char c) {
        return static_cast<char>(std::tolower(c));
    });
    origin += "://";
    std::string normalized_host = host;
    std::transform(normalized_host.begin(), normalized_host.end(), normalized_host.begin(), [](unsigned char c) {
        return static_cast<char>(std::tolower(c));
    });
    origin += normalized_host;
    if (port) origin += ":" + std::string(port);
    curl_free(scheme);
    curl_free(host);
    if (port) curl_free(port);
    curl_url_cleanup(parsed);
    return origin;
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

void enqueue_sitemap(const std::string& input, const Config& cfg) {
    if (urls_fetched.load(std::memory_order_acquire) >= cfg.max_fetches) return;
    const std::string url = canonicalize_url(input);
    if (url.empty() || sitemap_document_count.fetch_add(1, std::memory_order_relaxed) >=
                            cfg.sitemap_document_limit) {
        sitemap_document_count.fetch_sub(1, std::memory_order_relaxed);
        return;
    }
    if (!sitemap_seen.insert(url)) {
        sitemap_document_count.fetch_sub(1, std::memory_order_relaxed);
        return;
    }

    pending_sitemaps.fetch_add(1, std::memory_order_acq_rel);
    SitemapWork work{url};
    while (!sitemap_queue.push(work)) {
        if (urls_fetched.load(std::memory_order_acquire) >= cfg.max_fetches) {
            pending_sitemaps.fetch_sub(1, std::memory_order_acq_rel);
            return;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
}

void submit_candidate(const std::string& input, const Config& cfg,
                      const frontier::OwnershipRouter& router,
                      metrics::CrawlMetrics* metrics, bool cluster_discovery) {
    if (urls_fetched.load(std::memory_order_acquire) >= cfg.max_fetches) return;
    const std::string url = canonicalize_url(input);
    if (url.empty() || url.length() > 2048 || !scraper::Parser::should_crawl(url)) return;
    const std::string site_key = site_key_for(url);
    if (site_key.empty()) return;
    if (!cluster_discovery && !router.shard_owns(core::fnv1a_64(site_key))) return;
    if (!candidate_seen.insert(url)) {
        if (metrics) metrics->candidate_duplicates.fetch_add(1, std::memory_order_relaxed);
        return;
    }
    if (discovered_url_count.fetch_add(1, std::memory_order_relaxed) >= cfg.url_discovery_limit) {
        discovered_url_count.fetch_sub(1, std::memory_order_relaxed);
        candidate_seen.erase(url);
        return;
    }

    pending_candidates.fetch_add(1, std::memory_order_acq_rel);
    while (!candidate_queue.push(url)) {
        if (urls_fetched.load(std::memory_order_acquire) >= cfg.max_fetches) {
            pending_candidates.fetch_sub(1, std::memory_order_acq_rel);
            discovered_url_count.fetch_sub(1, std::memory_order_relaxed);
            candidate_seen.erase(url);
            return;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
}

void enqueue_owned_url(const std::string& url, const Config& cfg,
                       frontier::TaskStore& tasks, metrics::CrawlMetrics* metrics) {
    const std::string site_key = site_key_for(url);
    if (site_key.empty()) return;

    pending_urls.fetch_add(1, std::memory_order_acq_rel);
    for (;;) {
        const auto status = tasks.enqueue(url, site_key);
        if (status == frontier::EnqueueStatus::Accepted) return;
        if (status == frontier::EnqueueStatus::Duplicate ||
            status == frontier::EnqueueStatus::NotOwned) {
            pending_urls.fetch_sub(1, std::memory_order_acq_rel);
            return;
        }
        if (metrics) metrics->enqueue_queue_full.fetch_add(1, std::memory_order_relaxed);
        if (urls_fetched.load(std::memory_order_acquire) >= cfg.max_fetches) {
            pending_urls.fetch_sub(1, std::memory_order_acq_rel);
            return;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
}

std::string default_cc_pattern(const Config& cfg) {
    if (!cfg.cc_url_pattern.empty()) return cfg.cc_url_pattern;
    if (!cfg.seed_urls.empty()) {
        const std::string host = site_key_for(cfg.seed_urls.front());
        if (!host.empty()) return host + "/*";
    }
    return {};
}

void run_url_generator(const Config& cfg, const frontier::OwnershipRouter& router,
                       output::AsyncLogSink& log_sink, metrics::CrawlMetrics* metrics,
                       bool cluster_discovery) {
    discovery::UrlGeneratorOptions options;
    options.seed_urls = cfg.seed_urls;
    options.seed_file = cfg.seed_file;
    options.keywords = cfg.keywords;
    options.enable_search_seeds = cfg.enable_search_seed_source;
    options.seed_max_keywords = cfg.seed_max_keywords;
    options.seed_query_limit = cfg.seed_query_limit;
    options.enable_sitemap_bootstrap = cfg.enable_sitemap_bootstrap;
    options.sitemap_bootstrap_parallel = cfg.sitemap_bootstrap_parallel;
    options.cc_index = cfg.cc_index;
    options.cc_url_pattern = default_cc_pattern(cfg);
    options.cc_limit = cfg.cc_limit;
    options.cc_page_size = cfg.cc_page_size;
    options.path_wordlist = cfg.path_wordlist;
    options.path_wordlist_limit = cfg.path_wordlist_limit;

    for (const auto& seed : cfg.seed_urls) {
        const std::string origin = origin_for_url(seed);
        if (!origin.empty()) options.path_origins.push_back(origin);
    }

    if (!cfg.cc_index.empty() && options.cc_url_pattern.empty()) {
        log_sink.emit("[WARN] --cc-index set but no --cc-pattern and no seed host to derive from.");
    }

    discovery::UrlGeneratorPipeline pipeline;
    pipeline.configure(std::move(options));
    pipeline.start([&](const discovery::UrlProvenance& item) {
        if (metrics) metrics->generator_urls_emitted.fetch_add(1, std::memory_order_relaxed);
        submit_candidate(item.url, cfg, router, metrics, cluster_discovery);
    });
    pipeline.join();
    seed_generation_done.store(true, std::memory_order_release);
}

// ---------------------------------------------------------------------------
// main
// ---------------------------------------------------------------------------
int main(int argc, char* argv[]) {
    curl_global_init(CURL_GLOBAL_DEFAULT);

    Config cfg = parse_args(argc, argv);

    if (cfg.seed_urls.empty() && cfg.seed_file.empty() && cfg.cc_index.empty() &&
        cfg.path_wordlist.empty() &&
        !(cfg.enable_search_seed_source && !cfg.keywords.empty())) {
        std::cerr << "Usage: " << argv[0]
                  << " --seed <url1,url2> [--seed-file urls.txt]"
                  << " [--nodes 1] [--threads 16] [--batch-size 32]"
                  << " [--max-fetches 50] [--url-limit 100000]"
                  << " [--sitemap-limit 10000]"
                  << " [--keywords kw1,kw2 --search-seeds]"
                  << " [--shard-id 0] [--total-shards 1]"
                  << " [--host-max-inflight 4] [--host-interval-ms 0]"
                  << " [--redis-url 127.0.0.1:6379]"
                  << " [--node-id id] [--member-file members.txt]"
                  << " [--etcd-endpoints 127.0.0.1:2379]"
                  << " [--cc-index auto] [--cc-pattern 'example.com/*'] [--cc-limit 50000]"
                  << " [--path-wordlist paths.txt]"
                  << " [--cluster --redis-url URL --member-file members.txt --node-id id]\n";
        curl_global_cleanup();
        return 1;
    }

    output::AsyncLogSink log_sink;
    metrics::CrawlMetrics crawl_metrics;
    metrics::StreamMetricsReporter metrics_reporter;
    const coordination::InstanceIdentity instance =
        coordination::current_instance(cfg.node_id);

    std::unique_ptr<coordination::PeerDirectory> peer_directory;
    if (!cfg.etcd_endpoints.empty()) {
        peer_directory = std::make_unique<coordination::EtcdPeerDirectory>(
            cfg.etcd_endpoints, cfg.etcd_membership_key, cfg.node_id, cfg.shard_id,
            cfg.total_shards);
        peer_directory->start_background_refresh(std::chrono::seconds(5));
    } else {
        peer_directory = std::make_unique<coordination::FixedPeerDirectory>(
            cfg.member_file, cfg.node_id, cfg.shard_id, cfg.total_shards);
    }

    int effective_shard_id = cfg.shard_id;
    if (const auto self = peer_directory->self()) effective_shard_id = self->shard_id;
    const int effective_total_shards = peer_directory->total_shards();
    const std::uint64_t membership_epoch = peer_directory->membership_epoch();

    coordination::ClusterCoordinator cluster_coordinator(*peer_directory, instance,
                                                         cfg.cluster_mode);
    try {
        cluster_coordinator.validate_or_throw();
    } catch (const std::exception& ex) {
        log_sink.emit(std::string("[ERROR] ") + ex.what());
        curl_global_cleanup();
        return 2;
    }

    std::string cluster_owner_id;
    if (auto* fixed = dynamic_cast<coordination::FixedPeerDirectory*>(peer_directory.get())) {
        cluster_owner_id = fixed->cluster_owner_id();
    }
    const bool is_cluster_owner =
        cluster_coordinator.is_cluster_owner(cluster_owner_id);

    frontier::LocalNodeFrontier node_frontier(static_cast<std::size_t>(cfg.nodes));
    frontier::FixedShardOwnershipRouter ownership_router(effective_shard_id, effective_total_shards);
    frontier::HostGovernor host_governor(
        cfg.host_max_inflight, std::chrono::milliseconds(cfg.host_interval_ms));
    frontier::LocalNodeTaskStore local_task_store(
        ownership_router, node_frontier, node_frontier.size());
    frontier::TaskStore* active_store = &local_task_store;

#if defined(CRAWLER_HAS_REDIS)
    std::optional<frontier::RedisTaskStore> redis_task_store;
    std::optional<frontier::RedisFrontierDrainer> redis_drainer;
    std::optional<frontier::RedisLeaseReaper> redis_lease_reaper;
    frontier::RedisTaskStore* redis_store_ptr = nullptr;
    if (!cfg.redis_url.empty()) {
        redis_task_store.emplace(cfg.redis_url, effective_shard_id, ownership_router,
                                 node_frontier.size(), std::chrono::seconds(cfg.redis_lease_sec),
                                 &crawl_metrics, cfg.cluster_mode);
        redis_store_ptr = &redis_task_store.value();
        active_store = redis_store_ptr;
        redis_drainer.emplace(redis_task_store.value(), node_frontier, node_frontier.size());
        redis_drainer->start();
        redis_lease_reaper.emplace(redis_task_store.value(), std::chrono::seconds(1));
        redis_lease_reaper->start();
    }
#else
    frontier::RedisTaskStore* redis_store_ptr = nullptr;
    if (!cfg.redis_url.empty()) {
        log_sink.emit("[WARN] --redis-url ignored; build without hiredis (install hiredis-devel).");
    }
#endif

#if defined(CRAWLER_HAS_SQLITE)
    std::optional<frontier::SqliteTaskJournal> task_journal;
    std::optional<frontier::JournalingTaskStore> journaling_task_store;
    if (!cfg.state_db.empty()) {
        task_journal.emplace(cfg.state_db);
        journaling_task_store.emplace(*active_store, task_journal.value());
        active_store = &journaling_task_store.value();
        for (const auto& pending : task_journal->pending_tasks()) {
            active_store->enqueue(pending.canonical_url, pending.hostname);
        }
    }
#else
    if (!cfg.state_db.empty()) {
        log_sink.emit("[WARN] --state-db ignored; build without sqlite (install sqlite-devel).");
    }
#endif

    frontier::TaskStore* task_store = active_store;
    if (cfg.cluster_mode && !cfg.redis_url.empty() && redis_store_ptr == nullptr) {
        log_sink.emit("[ERROR] --cluster could not start RedisTaskStore (is hiredis installed?).");
        curl_global_cleanup();
        return 2;
    }

    output::AsyncJsonlSink jsonl_sink;
    frontier::NodeFrontierScheduler frontier_scheduler(node_frontier, host_governor, site_key_for);
    frontier_scheduler.start();

    metrics_reporter.start(
        [&](std::ostringstream& line) {
            line << ",\"urls_fetched\":" << urls_fetched.load()
                 << ",\"pending_urls\":" << pending_urls.load()
                 << ",\"pending_candidates\":" << pending_candidates.load()
                 << ",\"pending_parse\":" << pending_parse.load()
                 << ",\"pending_sitemaps\":" << pending_sitemaps.load()
                 << ",\"transfers_started\":" << transfers_started.load()
                 << ",\"instance_id\":\"" << output::json_escape(instance.instance_id) << "\""
                 << ",\"machine_id\":\"" << output::json_escape(instance.machine_id) << "\""
                 << ",\"pid\":" << instance.pid
                 << ",\"cluster_owner\":" << (is_cluster_owner ? "true" : "false");
        },
        crawl_metrics, log_sink, std::chrono::milliseconds(cfg.metrics_interval_ms));

    {
        std::ostringstream info;
        info << "[INFO] Shard " << effective_shard_id << "/" << effective_total_shards
              << " | membership-epoch=" << membership_epoch
              << " | cluster=" << (cfg.cluster_mode ? "on" : "off")
              << " | instance=" << instance.instance_id
              << " | machine=" << instance.machine_id
              << " | pid=" << instance.pid
              << " | cluster_owner=" << (is_cluster_owner ? "yes" : "no")
              << " | logical-nodes=" << cfg.nodes
              << " | fetch-threads=" << cfg.threads
              << " | connection-slots=" << (cfg.threads * cfg.batch_size)
              << " | max=" << cfg.max_fetches
              << " | url-limit=" << cfg.url_discovery_limit
              << " | sitemap-limit=" << cfg.sitemap_document_limit
              << " | host-max-inflight=" << cfg.host_max_inflight
              << " | host-interval-ms=" << cfg.host_interval_ms
             << " | redis=" << (cfg.redis_url.empty() ? "off" : cfg.redis_url)
             << " | etcd=" << (cfg.etcd_endpoints.empty() ? "off" : cfg.etcd_endpoints)
             << " | concurrent_connections=" << (cfg.threads * cfg.batch_size);
        log_sink.emit(info.str());
    }

    auto t0 = std::chrono::high_resolution_clock::now();

    auto discovery_should_stop = [&]() {
        return urls_fetched.load(std::memory_order_acquire) >= cfg.max_fetches ||
            (seed_generation_done.load(std::memory_order_acquire) &&
             pending_candidates.load(std::memory_order_acquire) == 0 &&
             pending_sitemaps.load(std::memory_order_acquire) == 0);
    };

    const int candidate_workers_count = !cfg.cc_index.empty()
        ? std::min(32, std::max(8, cfg.threads))
        : std::min(8, std::max(1, cfg.threads / 2));
    std::vector<std::thread> candidate_workers;
    candidate_workers.reserve(static_cast<size_t>(candidate_workers_count));
    for (int worker = 0; worker < candidate_workers_count; ++worker) {
        candidate_workers.emplace_back([&] {
            for (;;) {
                std::string url;
                if (candidate_queue.pop(url)) {
                    if (urls_fetched.load(std::memory_order_acquire) < cfg.max_fetches) {
                        const std::string site = site_key_for(url);
                        const std::string origin = origin_for_url(url);
                        const auto policy = robots_cache.for_url(url);
                        if (!policy->deny_all && !site.empty() && !origin.empty() &&
                            sitemap_host_checked.insert(origin)) {
                            if (policy->sitemaps.empty()) {
                                enqueue_sitemap(origin + "/sitemap.xml", cfg);
                            } else {
                                for (const auto& sitemap : policy->sitemaps) enqueue_sitemap(sitemap, cfg);
                            }
                        }
                        if (!policy->deny_all && policy->allows(robots_target(url))) {
                            enqueue_owned_url(url, cfg, *task_store, &crawl_metrics);
                        }
                    }
                    pending_candidates.fetch_sub(1, std::memory_order_acq_rel);
                    continue;
                }
                if (discovery_should_stop()) return;
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
        });
    }

    const int sitemap_workers_count = std::min(2, std::max(1, cfg.threads / 4));
    std::vector<std::thread> sitemap_workers;
    sitemap_workers.reserve(static_cast<size_t>(sitemap_workers_count));
    for (int worker = 0; worker < sitemap_workers_count; ++worker) {
        sitemap_workers.emplace_back([&] {
            for (;;) {
                SitemapWork work;
                if (sitemap_queue.pop(work)) {
                    if (urls_fetched.load(std::memory_order_acquire) < cfg.max_fetches) {
                        const auto response = discovery::fetch_text(work.url, discovery::SitemapBodyLimit);
                        if (response.transport_ok && response.status >= 200 && response.status < 300) {
                            auto document = discovery::parse_sitemap(response.body);
                            const size_t max_entries = 50000;
                            if (document.locations.size() > max_entries) {
                                document.locations.resize(max_entries);
                            }
                            for (const auto& location : document.locations) {
                                if (urls_fetched.load(std::memory_order_acquire) >= cfg.max_fetches) break;
                                if (document.is_index) enqueue_sitemap(location, cfg);
                                else submit_candidate(location, cfg, ownership_router, &crawl_metrics,
                                                      cfg.cluster_mode);
                            }
                        } else if (response.status == 404 &&
                                   work.url.ends_with("/sitemap.xml")) {
                            enqueue_sitemap(work.url.substr(0, work.url.size() - 11) +
                                            "/sitemap_index.xml", cfg);
                        }
                    }
                    pending_sitemaps.fetch_sub(1, std::memory_order_acq_rel);
                    continue;
                }
                if (discovery_should_stop()) return;
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
        });
    }

    const int parse_workers_count = std::min(8, std::max(1, cfg.threads / 2));
    std::vector<std::thread> parse_workers;
    parse_workers.reserve(static_cast<size_t>(parse_workers_count));

    auto crawl_should_stop = [&]() {
        if (urls_fetched.load(std::memory_order_acquire) >= cfg.max_fetches) return true;
        if (!seed_generation_done.load(std::memory_order_acquire)) return false;
        if (pending_candidates.load(std::memory_order_acquire) != 0) return false;
        if (pending_sitemaps.load(std::memory_order_acquire) != 0) return false;
        if (pending_parse.load(std::memory_order_acquire) != 0) return false;
        if (pending_urls.load(std::memory_order_acquire) != 0) return false;
        // With Redis, allow a short drain window after discovery quiesces.
        if (!cfg.redis_url.empty()) {
            static std::chrono::steady_clock::time_point discovery_quiesced_at{};
            static bool armed = false;
            if (!armed) {
                discovery_quiesced_at = std::chrono::steady_clock::now();
                armed = true;
            }
            const auto elapsed = std::chrono::steady_clock::now() - discovery_quiesced_at;
            return elapsed > std::chrono::seconds(3);
        }
        return true;
    };

    for (int worker = 0; worker < parse_workers_count; ++worker) {
        parse_workers.emplace_back([&] {
            for (;;) {
                ParseJob job;
                if (parse_queue.pop(job)) {
                    int completed = urls_fetched.load(std::memory_order_relaxed);
                    while (completed < cfg.max_fetches &&
                           !urls_fetched.compare_exchange_weak(
                               completed, completed + 1,
                               std::memory_order_acq_rel,
                               std::memory_order_relaxed)) {
                    }
                    if (completed >= cfg.max_fetches) {
                        pending_urls.fetch_sub(1, std::memory_order_acq_rel);
                        pending_parse.fetch_sub(1, std::memory_order_acq_rel);
                        continue;
                    }

                    auto parsed = scraper::Parser::parse(job.result.body, cfg.keywords);
                    std::ostringstream line;
                    line << "{\"url\":\"" << output::json_escape(job.result.url)
                         << "\",\"status\":" << job.result.status_code
                         << ",\"score\":" << parsed.keyword_score
                         << ",\"links\":" << parsed.links.size()
                         << ",\"shard\":" << effective_shard_id
                         << ",\"membership_epoch\":" << membership_epoch
                         << ",\"node\":" << job.node_id
                         << "}";
                    jsonl_sink.emit(line.str());
#if defined(CRAWLER_HAS_REDIS)
                    if (redis_store_ptr) redis_store_ptr->mark_fetched(job.result.url);
#endif
#if defined(CRAWLER_HAS_SQLITE)
                    if (task_journal) task_journal->mark_fetched(job.result.url);
#endif
                    for (const auto& link : parsed.links) {
                        submit_candidate(resolve_url(job.result.url, link), cfg, ownership_router,
                                         &crawl_metrics, cfg.cluster_mode);
                    }
                    pending_urls.fetch_sub(1, std::memory_order_acq_rel);
                    pending_parse.fetch_sub(1, std::memory_order_acq_rel);
                    continue;
                }
                if (crawl_should_stop()) return;
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
        });
    }

    std::vector<net::StreamStats> worker_stats(static_cast<size_t>(cfg.threads));
    std::vector<std::thread> workers;
    workers.reserve(static_cast<size_t>(cfg.threads));

    int worker_id = 0;
    for (int node_id = 0; node_id < cfg.nodes; ++node_id) {
        const int node_threads = cfg.threads / cfg.nodes +
            (node_id < cfg.threads % cfg.nodes ? 1 : 0);
        for (int local_worker = 0; local_worker < node_threads; ++local_worker, ++worker_id) {
            workers.emplace_back([&, node_id, worker_id] {
                // Each logical node owns a queue and its fetch loops. Each
                // CURLM handle stays confined to one OS thread.
                net::MultiHttpClient client(cfg.batch_size);

                auto next_url = [&]() -> std::optional<std::string> {
                    if (urls_fetched.load(std::memory_order_acquire) >= cfg.max_fetches) {
                        return std::nullopt;
                    }

                    std::string url;
                    if (!node_frontier.pop_for_fetch(
                            static_cast<std::size_t>(node_id), host_governor, site_key_for, url)) {
                        return std::nullopt;
                    }
                    transfers_started.fetch_add(1, std::memory_order_relaxed);
                    return url;
                };

                worker_stats[static_cast<size_t>(worker_id)] = client.fetch_stream(
                    next_url, [&](net::FetchResult&& res) {
                        const std::string host = site_key_for(res.url);
                        if (!host.empty()) host_governor.on_complete(host);

                        if (!res.success) {
                            {
                                log_sink.emit("[SKIP] " + res.url + " — " + res.error);
                            }
#if defined(CRAWLER_HAS_REDIS)
                            if (redis_store_ptr) redis_store_ptr->requeue_failed_fetch(res.url);
#endif
                            pending_urls.fetch_sub(1, std::memory_order_acq_rel);
                            return;
                        }

                        ParseJob job{std::move(res), node_id};
                        pending_parse.fetch_add(1, std::memory_order_acq_rel);
                        while (!parse_queue.push(job)) {
                            std::this_thread::sleep_for(std::chrono::milliseconds(1));
                        }
                    }, crawl_should_stop);
            });
        }
    }

    std::thread seed_generator([&] {
        run_url_generator(cfg, ownership_router, log_sink, &crawl_metrics, cfg.cluster_mode);
    });

    for (auto& worker : workers) worker.join();
    seed_generator.join();
    for (auto& worker : candidate_workers) worker.join();
    for (auto& worker : sitemap_workers) worker.join();
    for (auto& worker : parse_workers) worker.join();

    frontier_scheduler.stop();
    metrics_reporter.stop();
#if defined(CRAWLER_HAS_REDIS)
    if (redis_lease_reaper) redis_lease_reaper->stop();
    if (redis_drainer) redis_drainer->stop();
#endif
    peer_directory->stop_background_refresh();

    net::StreamStats stats;
    for (const auto& worker_stat : worker_stats) {
        stats.transfers_started += worker_stat.transfers_started;
        stats.transfers_completed += worker_stat.transfers_completed;
        stats.max_in_flight += worker_stat.max_in_flight;
    }

    auto elapsed = std::chrono::duration<double>(
        std::chrono::high_resolution_clock::now() - t0).count();

    {
        std::ostringstream summary;
        summary << "[INFO] Successful " << urls_fetched.load()
                << " of " << transfers_started.load() << " started requests"
                << " URLs in " << elapsed << "s"
                << " (" << (int)(urls_fetched.load() / elapsed) << " RPS)"
                << " | max_in_flight=" << stats.max_in_flight
                << " | transfers_started=" << stats.transfers_started;
        log_sink.emit(summary.str());
        std::ostringstream discovery;
        discovery << "[INFO] URL candidates=" << discovered_url_count.load()
                  << " | sitemap documents=" << sitemap_document_count.load();
        log_sink.emit(discovery.str());
    }

    jsonl_sink.shutdown();
    log_sink.shutdown();

    curl_global_cleanup();
    return 0;
}
