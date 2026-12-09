#pragma once
#include "discovery/url_source.hpp"
#include <fstream>
#include <string>
#include <vector>

namespace discovery {

// Expands each origin seed with paths from a wordlist (e.g. /admin, /api/v1).
class PathWordlistUrlSource final : public UrlSource {
public:
    PathWordlistUrlSource(std::vector<std::string> origins, std::string wordlist_path,
                          std::size_t max_urls)
        : origins_(std::move(origins)),
          wordlist_path_(std::move(wordlist_path)),
          max_urls_(max_urls) {}

    void emit(const std::function<void(UrlProvenance)>& sink) override {
        std::ifstream words(wordlist_path_);
        if (!words) return;

        std::size_t emitted = 0;
        std::string path;
        while (std::getline(words, path) && emitted < max_urls_) {
            const std::size_t first = path.find_first_not_of(" \t\r\n");
            if (first == std::string::npos || path[first] == '#') continue;
            const std::size_t last = path.find_last_not_of(" \t\r\n");
            path = path.substr(first, last - first + 1);
            if (path.empty()) continue;
            if (path[0] != '/') path.insert(path.begin(), '/');

            for (const auto& origin : origins_) {
                if (emitted >= max_urls_) return;
                sink(UrlProvenance{origin + path, "path-wordlist", 0});
                ++emitted;
            }
        }
    }

private:
    std::vector<std::string> origins_;
    std::string wordlist_path_;
    std::size_t max_urls_;
};

} // namespace discovery