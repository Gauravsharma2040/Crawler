#pragma once
#include <functional>
#include <optional>
#include <string>
#include <vector>

namespace net {

struct FetchResult {
    std::string url;
    int status_code = 0;
    std::string body;
    std::string error;
    bool success = false;
};

struct StreamStats {
    size_t transfers_started = 0;
    size_t transfers_completed = 0;
    size_t max_in_flight = 0;
};

// Async multi-connection HTTP fetcher using the libcurl multi interface.
// A single instance manages up to max_connections simultaneous in-flight requests,
// driven by an epoll/kqueue event loop (curl_multi_poll). This eliminates the
// per-request thread blocking that limits curl_easy_perform.
class MultiHttpClient {
public:
    explicit MultiHttpClient(int max_connections = 32);
    ~MultiHttpClient();

    MultiHttpClient(const MultiHttpClient&) = delete;
    MultiHttpClient& operator=(const MultiHttpClient&) = delete;

    // Fetch all URLs concurrently. Blocks until every request is done or timed out.
    std::vector<FetchResult> fetch_batch(const std::vector<std::string>& urls);

    // Keeps up to max_connections requests in flight. After each completion,
    // it asks next_url for more work so the connection pool stays full without
    // waiting for an entire batch to finish.
    StreamStats fetch_stream(
        const std::function<std::optional<std::string>()>& next_url,
        const std::function<void(FetchResult&&)>& on_complete,
        const std::function<bool()>& should_stop);

private:
    void* multi_handle_; // CURLM*
    int   max_connections_;
};

} // namespace net
