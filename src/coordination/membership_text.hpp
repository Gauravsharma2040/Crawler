#pragma once
#include "coordination/peer_directory.hpp"
#include <cstdint>
#include <fstream>
#include <sstream>
#include <string>
#include <string_view>

namespace coordination {

inline bool parse_membership_text(std::string_view text, std::uint64_t& epoch_out,
                                  std::vector<PeerRecord>& members_out,
                                  std::string* self_node_id = nullptr,
                                  std::string* cluster_owner_id = nullptr) {
    members_out.clear();
    epoch_out = 0;
    bool saw_epoch = false;

    std::istringstream stream{std::string(text)};
    std::string line;
    while (std::getline(stream, line)) {
        const std::size_t hash = line.find('#');
        if (hash != std::string::npos) line = line.substr(0, hash);
        const std::size_t first = line.find_first_not_of(" \t\r\n");
        if (first == std::string::npos) continue;
        const std::size_t last = line.find_last_not_of(" \t\r\n");
        line = line.substr(first, last - first + 1);
        if (line.empty()) continue;

        std::istringstream parts(line);
        std::string keyword;
        parts >> keyword;
        if (keyword == "epoch") {
            parts >> epoch_out;
            saw_epoch = true;
            continue;
        }
        if (keyword == "self" && self_node_id) {
            parts >> *self_node_id;
            continue;
        }
        if (keyword == "owner" && cluster_owner_id) {
            parts >> *cluster_owner_id;
            continue;
        }
        if (keyword == "shard" || keyword == "node" || keyword == "member") {
            PeerRecord peer;
            parts >> peer.node_id >> peer.shard_id;
            if (!peer.node_id.empty()) members_out.push_back(std::move(peer));
            continue;
        }

        // Legacy: node_id,shard_id
        std::string node_id;
        int shard_id = 0;
        std::stringstream csv(line);
        if (std::getline(csv, node_id, ',') && csv >> shard_id) {
            if (!node_id.empty()) members_out.push_back(PeerRecord{node_id, shard_id});
        }
    }

    return saw_epoch || !members_out.empty();
}

inline bool load_membership_file(const std::string& path, std::uint64_t& epoch_out,
                                 std::vector<PeerRecord>& members_out, std::string* self_node_id,
                                 std::string* cluster_owner_id = nullptr) {
    std::ifstream file(path);
    if (!file) return false;
    std::ostringstream buffer;
    buffer << file.rdbuf();
    return parse_membership_text(buffer.str(), epoch_out, members_out, self_node_id,
                                cluster_owner_id);
}

} // namespace coordination