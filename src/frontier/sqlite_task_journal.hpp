#pragma once
#include "frontier/task_store.hpp"
#include <sqlite3.h>
#include <mutex>
#include <string>
#include <string_view>
#include <vector>

namespace frontier {

struct PendingJournalEntry {
    std::string canonical_url;
    std::string hostname;
};

class SqliteTaskJournal {
public:
    explicit SqliteTaskJournal(std::string db_path);
    ~SqliteTaskJournal();

    SqliteTaskJournal(const SqliteTaskJournal&) = delete;
    SqliteTaskJournal& operator=(const SqliteTaskJournal&) = delete;

    void record_queued(std::string_view canonical_url, std::string_view hostname);
    void mark_fetched(std::string_view canonical_url);
    [[nodiscard]] std::vector<PendingJournalEntry> pending_tasks() const;

private:
    sqlite3* db_ = nullptr;
    mutable std::mutex mutex_;
};

class JournalingTaskStore final : public TaskStore {
public:
    JournalingTaskStore(TaskStore& inner, SqliteTaskJournal& journal)
        : inner_(inner), journal_(journal) {}

    [[nodiscard]] EnqueueStatus enqueue(std::string_view canonical_url,
                                        std::string_view hostname) override {
        const EnqueueStatus status = inner_.enqueue(canonical_url, hostname);
        if (status == EnqueueStatus::Accepted) journal_.record_queued(canonical_url, hostname);
        return status;
    }

private:
    TaskStore& inner_;
    SqliteTaskJournal& journal_;
};

} // namespace frontier