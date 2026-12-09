#include "discovery/common_crawl_source.hpp"
#include "discovery/json_line.hpp"
#include <curl/curl.h>
#include <sstream>
#include <stdexcept>

namespace discovery {

namespace {

size_t append_to_string(void* contents, size_t size, size_t nmemb, void* userp) {
    auto* out = static_cast<std::string*>(userp);
    out->append(static_cast<const char*>(contents), size * nmemb);
    return size * nmemb;
}

std::string http_get(const std::string& url) {
    std::string body;
    CURL* curl = curl_easy_init();
    if (!curl) return {};
    curl_easy_setopt(curl, CURLOPT_URL, url.c_str());
    curl_easy_setopt(curl, CURLOPT_WRITEFUNCTION, append_to_string);
    curl_easy_setopt(curl, CURLOPT_WRITEDATA, &body);
    curl_easy_setopt(curl, CURLOPT_FOLLOWLOCATION, 1L);
    curl_easy_setopt(curl, CURLOPT_TIMEOUT, 120L);
    curl_easy_setopt(curl, CURLOPT_USERAGENT, "CrawlerBot/0.1");
    const CURLcode rc = curl_easy_perform(curl);
    curl_easy_cleanup(curl);
    return rc == CURLE_OK ? body : std::string{};
}

} // namespace

CommonCrawlUrlSource::CommonCrawlUrlSource(std::string index_id, std::string url_pattern,
                                           std::size_t limit, std::size_t page_size)
    : index_id_(std::move(index_id)),
      url_pattern_(std::move(url_pattern)),
      limit_(limit),
      page_size_(page_size > 0 ? page_size : 2000) {}

std::string CommonCrawlUrlSource::resolve_latest_index_id() {
    const std::string body = http_get("https://index.commoncrawl.org/collinfo.json");
    const std::size_t pos = body.find("\"id\":\"CC-MAIN-");
    if (pos == std::string::npos) return {};
    const std::size_t start = pos + 6;
    const std::size_t end = body.find('"', start);
    if (end == std::string::npos) return {};
    return body.substr(start, end - start);
}

void CommonCrawlUrlSource::emit(const std::function<void(UrlProvenance)>& sink) {
    if (index_id_.empty() || url_pattern_.empty()) return;

    std::size_t emitted = 0;
  CURL* curl = curl_easy_init();
    for (std::size_t page = 0; emitted < limit_; ++page) {
        char* pattern_esc = curl_easy_escape(
            curl, url_pattern_.c_str(), static_cast<int>(url_pattern_.size()));
        if (!pattern_esc) break;
        std::ostringstream api;
        api << "https://index.commoncrawl.org/" << index_id_
            << "?url=" << pattern_esc
            << "&output=json&limit=" << std::min(page_size_, limit_ - emitted)
            << "&page=" << page;
        curl_free(pattern_esc);

        const std::string body = http_get(api.str());
        if (body.empty()) break;

        std::size_t page_hits = 0;
        std::istringstream lines(body);
        std::string line;
        while (std::getline(lines, line)) {
            const std::string found = url_from_json_line(line);
            if (found.empty()) continue;
            sink(UrlProvenance{found, "common-crawl", 0});
            ++emitted;
            ++page_hits;
            if (emitted >= limit_) return;
        }
        if (page_hits == 0) break;
    }
    curl_easy_cleanup(curl);
}

} // namespace discovery