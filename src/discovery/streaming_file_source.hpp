#pragma once
#include "discovery/url_source.hpp"
#include <fstream>
#include <string>

namespace discovery {

// Streams URLs line-by-line from multi-gigabyte lists without loading into RAM.
class StreamingFileUrlSource final : public UrlSource {
public:
    StreamingFileUrlSource(std::string path, std::string source_name = "url-list")
        : path_(std::move(path)), source_name_(std::move(source_name)) {}

    void emit(const std::function<void(UrlProvenance)>& sink) override {
        std::ifstream input(path_);
        if (!input) return;
        std::string line;
        while (std::getline(input, line)) {
            const std::size_t first = line.find_first_not_of(" \t\r\n");
            if (first == std::string::npos || line[first] == '#') continue;
            const std::size_t last = line.find_last_not_of(" \t\r\n");
            sink(UrlProvenance{line.substr(first, last - first + 1), source_name_, 0});
        }
    }

private:
    std::string path_;
    std::string source_name_;
};

} // namespace discovery