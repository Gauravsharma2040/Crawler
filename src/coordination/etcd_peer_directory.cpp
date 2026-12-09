#include "coordination/etcd_peer_directory.hpp"
#include "coordination/membership_text.hpp"
#include "core/base64.hpp"
#include <algorithm>
#include <curl/curl.h>
#include <sstream>
#include <stdexcept>
#include <thread>

namespace coordination {

namespace {

size_t append_to_string(void* contents, size_t size, size_t nmemb, void* userp) {
    auto* out = static_cast<std::string*>(userp);
    out->append(static_cast<const char*>(contents), size * nmemb);
    return size * nmemb;
}

std::string extract_v3_value(const std::string& response_body) {
    const std::string marker = "\"value\":\"";
    const std::size_t start = response_body.find(marker);
    if (start == std::string::npos) return {};
    std::size_t pos = start + marker.size();
    std::string encoded;
    while (pos < response_body.size() && response_body[pos] != '"') {
        if (response_body[pos] == '\\' && pos + 1 < response_body.size()) {
            encoded.push_back(response_body[pos + 1]);
            pos += 2;
            continue;
        }
        encoded.push_back(response_body[pos]);
        ++pos;
    }
    return core::base64_decode(encoded);
}

} // namespace

EtcdPeerDirectory::EtcdPeerDirectory(std::string endpoint, std::string membership_key,
                                     std::string self_node_id, int fallback_shard_id,
                                     int fallback_total_shards)
    : endpoint_(std::move(endpoint)),
      membership_key_(std::move(membership_key)),
      self_node_id_(std::move(self_node_id)),
      fallback_shard_id_(fallback_shard_id),
      fallback_total_shards_(fallback_total_shards) {
    if (endpoint_.find("://") == std::string::npos) endpoint_ = "http://" + endpoint_;
    refresh();
}

EtcdPeerDirectory::~EtcdPeerDirectory() { stop_background_refresh(); }

std::uint64_t EtcdPeerDirectory::membership_epoch() const noexcept {
    std::lock_guard lock(mutex_);
    return epoch_;
}

std::vector<PeerRecord> EtcdPeerDirectory::members() const {
    std::lock_guard lock(mutex_);
    return members_;
}

std::optional<PeerRecord> EtcdPeerDirectory::self() const {
    std::lock_guard lock(mutex_);
    for (const PeerRecord& peer : members_) {
        if (!self_node_id_.empty() && peer.node_id == self_node_id_) return peer;
    }
    if (!members_.empty() && fallback_shard_id_ >= 0 &&
        fallback_shard_id_ < static_cast<int>(members_.size())) {
        return members_[static_cast<std::size_t>(fallback_shard_id_)];
    }
    return std::nullopt;
}

int EtcdPeerDirectory::total_shards() const {
    std::lock_guard lock(mutex_);
    if (members_.empty()) return std::max(1, fallback_total_shards_);
    int max_shard = 0;
    for (const PeerRecord& peer : members_) max_shard = std::max(max_shard, peer.shard_id);
    return std::max(max_shard + 1, static_cast<int>(members_.size()));
}

bool EtcdPeerDirectory::fetch_membership_text(std::string& text_out) const {
    const std::string key_b64 = core::base64_encode(membership_key_);
    std::string range_end_key = membership_key_;
    if (!range_end_key.empty()) {
        ++range_end_key.back();
    }
    const std::string range_end = core::base64_encode(range_end_key);
    const std::string body =
        std::string("{\"key\":\"") + key_b64 + "\",\"range_end\":\"" + range_end + "\"}";

    std::string response;
    CURL* curl = curl_easy_init();
    if (!curl) return false;

    const std::string url = endpoint_ + "/v3/kv/range";
    curl_easy_setopt(curl, CURLOPT_URL, url.c_str());
    curl_easy_setopt(curl, CURLOPT_POST, 1L);
    curl_easy_setopt(curl, CURLOPT_POSTFIELDS, body.c_str());
    curl_easy_setopt(curl, CURLOPT_WRITEFUNCTION, append_to_string);
    curl_easy_setopt(curl, CURLOPT_WRITEDATA, &response);
    curl_easy_setopt(curl, CURLOPT_TIMEOUT, 5L);

    struct curl_slist* headers = nullptr;
    headers = curl_slist_append(headers, "Content-Type: application/json");
    curl_easy_setopt(curl, CURLOPT_HTTPHEADER, headers);

    const CURLcode rc = curl_easy_perform(curl);
    curl_slist_free_all(headers);
    curl_easy_cleanup(curl);
    if (rc != CURLE_OK) return false;

    text_out = extract_v3_value(response);
    return !text_out.empty();
}

bool EtcdPeerDirectory::refresh() {
    std::string text;
    if (!fetch_membership_text(text)) return false;

    std::uint64_t epoch = 0;
    std::vector<PeerRecord> loaded;
    std::string self_id = self_node_id_;
    if (!parse_membership_text(text, epoch, loaded, &self_id)) return false;

    std::lock_guard lock(mutex_);
    epoch_ = epoch;
    members_ = std::move(loaded);
    if (!self_id.empty()) self_node_id_ = std::move(self_id);
    return true;
}

void EtcdPeerDirectory::start_background_refresh(std::chrono::seconds interval) {
    stop_background_refresh();
    stop_refresh_.store(false, std::memory_order_release);
    refresh_thread_ = std::thread([this, interval] { refresh_loop(interval); });
}

void EtcdPeerDirectory::stop_background_refresh() {
    stop_refresh_.store(true, std::memory_order_release);
    if (refresh_thread_.joinable()) refresh_thread_.join();
}

void EtcdPeerDirectory::refresh_loop(std::chrono::seconds interval) {
    while (!stop_refresh_.load(std::memory_order_acquire)) {
        refresh();
        std::this_thread::sleep_for(interval);
    }
}

} // namespace coordination