# High‑Performance C++ Crawler & Scraper

This repository implements a ultra‑fast, thread‑pool‑based web crawler and a no‑poll scraper written in modern C++. It is designed for latency‑critical environments such as high‑frequency‑trading infra.

## Features
- Thread‑pool with custom allocator hooks (placeholder for future optimization).
- Async HTTP fetching via **libcurl** (CURL multi interface).
- Fast HTML parsing using **Gumbo**.
- Extraction rules via CSS selectors (via **gumbo‑query**).
- Output as newline‑delimited JSON (compatible with downstream ML pipelines).
- Build with **CMake** – works on Linux, macOS and Windows (via WSL).

## Build
`ash
mkdir build && cd build
cmake .. -DCMAKE_BUILD_TYPE=Release
cmake --build .
`

## Usage
`ash
./crawler --seed https://example.com --depth 2 --threads 8 > output.jsonl
`

## License
MIT
