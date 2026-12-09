#include "frontier/sqlite_task_journal.hpp"
#include <stdexcept>

namespace frontier {

SqliteTaskJournal::SqliteTaskJournal(std::string db_path) {
    if (sqlite3_open(db_path.c_str(), &db_) != SQLITE_OK) {
        throw std::runtime_error("sqlite3_open failed");
    }
    const char* ddl =
        "CREATE TABLE IF NOT EXISTS crawl_tasks("
        "url TEXT PRIMARY KEY,"
        "hostname TEXT NOT NULL,"
        "state TEXT NOT NULL"
        ");";
    char* err = nullptr;
    if (sqlite3_exec(db_, ddl, nullptr, nullptr, &err) != SQLITE_OK) {
        std::string message = err ? err : "sqlite ddl failed";
        sqlite3_free(err);
        throw std::runtime_error(message);
    }
}

SqliteTaskJournal::~SqliteTaskJournal() {
    if (db_) sqlite3_close(db_);
}

void SqliteTaskJournal::record_queued(std::string_view canonical_url, std::string_view hostname) {
    std::lock_guard lock(mutex_);
    sqlite3_stmt* stmt = nullptr;
    if (sqlite3_prepare_v2(db_,
            "INSERT OR IGNORE INTO crawl_tasks(url, hostname, state) VALUES(?, ?, 'queued')",
            -1, &stmt, nullptr) != SQLITE_OK) {
        return;
    }
    sqlite3_bind_text(stmt, 1, canonical_url.data(), static_cast<int>(canonical_url.size()),
                      SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt, 2, hostname.data(), static_cast<int>(hostname.size()), SQLITE_TRANSIENT);
    sqlite3_step(stmt);
    sqlite3_finalize(stmt);
}

void SqliteTaskJournal::mark_fetched(std::string_view canonical_url) {
    std::lock_guard lock(mutex_);
    sqlite3_stmt* stmt = nullptr;
    if (sqlite3_prepare_v2(db_,
            "UPDATE crawl_tasks SET state='fetched' WHERE url=?",
            -1, &stmt, nullptr) != SQLITE_OK) {
        return;
    }
    sqlite3_bind_text(stmt, 1, canonical_url.data(), static_cast<int>(canonical_url.size()),
                      SQLITE_TRANSIENT);
    sqlite3_step(stmt);
    sqlite3_finalize(stmt);
}

std::vector<PendingJournalEntry> SqliteTaskJournal::pending_tasks() const {
    std::vector<PendingJournalEntry> out;
    std::lock_guard lock(mutex_);
    sqlite3_stmt* stmt = nullptr;
    if (sqlite3_prepare_v2(db_,
            "SELECT url, hostname FROM crawl_tasks WHERE state='queued'",
            -1, &stmt, nullptr) != SQLITE_OK) {
        return out;
    }
    while (sqlite3_step(stmt) == SQLITE_ROW) {
        PendingJournalEntry entry;
        if (const char* url = reinterpret_cast<const char*>(sqlite3_column_text(stmt, 0))) {
            entry.canonical_url = url;
        }
        if (const char* host = reinterpret_cast<const char*>(sqlite3_column_text(stmt, 1))) {
            entry.hostname = host;
        }
        if (!entry.canonical_url.empty()) out.push_back(std::move(entry));
    }
    sqlite3_finalize(stmt);
    return out;
}

} // namespace frontier