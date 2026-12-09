#include "multi_http_client.hpp"
#include <algorithm>
#include <chrono>
#include <curl/curl.h>
#include <map>
#include <stdexcept>
#include <thread>
#include <unordered_map>

namespace net {

namespace {
    size_t write_callback(void* contents, size_t size, size_t nmemb, void* userp) {
        auto* buf = static_cast<std::string*>(userp);
        buf->append(static_cast<const char*>(contents), size * nmemb);
        return size * nmemb;
    }

    CURL* make_easy_handle(const std::string& url, std::string* body_buf) {
        CURL* easy = curl_easy_init();
        if (!easy) return nullptr;
        curl_easy_setopt(easy, CURLOPT_URL,              url.c_str());
        curl_easy_setopt(easy, CURLOPT_WRITEFUNCTION,    write_callback);
        curl_easy_setopt(easy, CURLOPT_WRITEDATA,        body_buf);
        curl_easy_setopt(easy, CURLOPT_FOLLOWLOCATION,   1L);
        curl_easy_setopt(easy, CURLOPT_MAXREDIRS,        5L);
        curl_easy_setopt(easy, CURLOPT_TIMEOUT,          8L);       // 8s total timeout (was 10s)
        curl_easy_setopt(easy, CURLOPT_CONNECTTIMEOUT,   4L);       // 4s connect timeout
        curl_easy_setopt(easy, CURLOPT_ACCEPT_ENCODING,  "");       // Let curl handle gzip/deflate
        curl_easy_setopt(easy, CURLOPT_HTTP_VERSION,     CURL_HTTP_VERSION_2TLS); // Prefer HTTP/2
        curl_easy_setopt(easy, CURLOPT_USERAGENT, "CrawlerBot/0.1");
        return easy;
    }
}

MultiHttpClient::MultiHttpClient(int max_connections) : max_connections_(max_connections) {
    CURLM* m = curl_multi_init();
    if (!m) throw std::runtime_error("Failed to init curl multi handle");
    curl_multi_setopt(m, CURLMOPT_MAXCONNECTS,           (long)max_connections);
    curl_multi_setopt(m, CURLMOPT_MAX_TOTAL_CONNECTIONS, (long)max_connections);
    multi_handle_ = m;
}

MultiHttpClient::~MultiHttpClient() {
    if (multi_handle_) {
        curl_multi_cleanup(static_cast<CURLM*>(multi_handle_));
    }
}

std::vector<FetchResult> MultiHttpClient::fetch_batch(const std::vector<std::string>& urls) {
    if (urls.empty()) return {};

    CURLM* multi = static_cast<CURLM*>(multi_handle_);

    // Each easy handle needs its own body buffer — use indices to avoid invalidation
    std::map<CURL*, size_t> handle_to_idx;
    std::vector<FetchResult> results(urls.size());
    std::vector<std::string> body_bufs(urls.size());

    for (size_t i = 0; i < urls.size(); ++i) {
        results[i].url = urls[i];
        CURL* easy = make_easy_handle(urls[i], &body_bufs[i]);
        if (easy) {
            curl_multi_add_handle(multi, easy);
            handle_to_idx[easy] = i;
        } else {
            results[i].error = "curl_easy_init failed";
        }
    }

    // Event loop: curl_multi_poll uses epoll/kqueue — zero busy-spin
    int still_running = 0;
    curl_multi_perform(multi, &still_running);

    while (still_running > 0) {
        int numfds = 0;
        // Blocks until I/O is ready or 1000ms elapses — no CPU burn
        curl_multi_poll(multi, nullptr, 0, 1000, &numfds);
        curl_multi_perform(multi, &still_running);
    }

    // Harvest completed transfers
    CURLMsg* msg;
    int msgs_left = 0;
    while ((msg = curl_multi_info_read(multi, &msgs_left))) {
        if (msg->msg != CURLMSG_DONE) continue;
        CURL* easy = msg->easy_handle;
        auto it = handle_to_idx.find(easy);
        if (it != handle_to_idx.end()) {
            size_t idx = it->second;
            results[idx].body = std::move(body_bufs[idx]);
            if (msg->data.result == CURLE_OK) {
                long http_code = 0;
                curl_easy_getinfo(easy, CURLINFO_RESPONSE_CODE, &http_code);
                results[idx].status_code = (int)http_code;
                results[idx].success     = (http_code >= 200 && http_code < 400);
            } else {
                results[idx].error = curl_easy_strerror(msg->data.result);
            }
        }
        curl_multi_remove_handle(multi, easy);
        curl_easy_cleanup(easy);
    }

    return results;
}

StreamStats MultiHttpClient::fetch_stream(
    const std::function<std::optional<std::string>()>& next_url,
    const std::function<void(FetchResult&&)>& on_complete,
    const std::function<bool()>& should_stop) {
    struct Transfer {
        std::string url;
        std::string body;
    };

    CURLM* multi = static_cast<CURLM*>(multi_handle_);
    std::unordered_map<CURL*, Transfer> transfers;
    StreamStats stats;

    auto fill_connections = [&] {
        while (transfers.size() < static_cast<size_t>(max_connections_)) {
            auto next = next_url();
            if (!next) return;

            CURL* easy = make_easy_handle(*next, nullptr);
            if (!easy) {
                on_complete(FetchResult{*next, 0, {}, "curl_easy_init failed", false});
                continue;
            }

            auto [it, inserted] = transfers.emplace(easy, Transfer{std::move(*next), {}});
            curl_easy_setopt(easy, CURLOPT_WRITEDATA, &it->second.body);
            curl_multi_add_handle(multi, easy);
            ++stats.transfers_started;
            stats.max_in_flight = std::max(stats.max_in_flight, transfers.size());
        }
    };

    auto collect_completed = [&] {
        CURLMsg* msg = nullptr;
        int messages_left = 0;
        while ((msg = curl_multi_info_read(multi, &messages_left))) {
            if (msg->msg != CURLMSG_DONE) continue;

            CURL* easy = msg->easy_handle;
            auto it = transfers.find(easy);
            if (it == transfers.end()) continue;

            FetchResult result;
            result.url = std::move(it->second.url);
            result.body = std::move(it->second.body);
            if (msg->data.result == CURLE_OK) {
                long http_code = 0;
                curl_easy_getinfo(easy, CURLINFO_RESPONSE_CODE, &http_code);
                result.status_code = static_cast<int>(http_code);
                result.success = http_code >= 200 && http_code < 400;
            } else {
                result.error = curl_easy_strerror(msg->data.result);
            }

            curl_multi_remove_handle(multi, easy);
            curl_easy_cleanup(easy);
            transfers.erase(it);
            ++stats.transfers_completed;
            on_complete(std::move(result));
        }
    };

    for (;;) {
        fill_connections();
        if (transfers.empty()) {
            if (should_stop()) break;
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
            continue;
        }

        int still_running = 0;
        curl_multi_perform(multi, &still_running);

        while (!transfers.empty()) {
            collect_completed();
            fill_connections();
            if (transfers.empty()) break;

            int numfds = 0;
            curl_multi_poll(multi, nullptr, 0, 1000, &numfds);
            curl_multi_perform(multi, &still_running);
        }
    }

    return stats;
}

} // namespace net
