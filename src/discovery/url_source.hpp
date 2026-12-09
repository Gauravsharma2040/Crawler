#pragma once
#include <functional>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

// Pluggable URL generators for the discovery pipeline. Push-side discovery
// (HTML links, sitemap entries, robots) runs in worker threads and calls
// submit_candidate(); only bootstrap URLs use UrlSource implementations here.

namespace discovery {

struct UrlProvenance {
    std::string url;
    std::string source;
    int depth = 0;
};

class UrlSource {
public:
    virtual ~UrlSource() = default;
    virtual void emit(const std::function<void(UrlProvenance)>& sink) = 0;
};

class SeedListSource final : public UrlSource {
public:
  SeedListSource(std::vector<std::string> seeds, std::string source_name = "seed")
      : seeds_(std::move(seeds)), source_name_(std::move(source_name)) {}

    void emit(const std::function<void(UrlProvenance)>& sink) override {
        for (const auto& url : seeds_) {
            sink(UrlProvenance{url, source_name_, 0});
        }
    }

private:
    std::vector<std::string> seeds_;
    std::string source_name_;
};

} // namespace discovery