#include "app/service.hpp"
#include "recording/recording.hpp"
#include <chrono>
#include <fcntl.h>
#include <iostream>
#include <mutex>
#include <sys/file.h>
#include <unistd.h>

namespace tick {
namespace fs = std::filesystem;

void log_event(boost::json::object event) {
    using namespace std::chrono;
    event["utc_ms"] = duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
    auto line = boost::json::serialize(event);
    static std::mutex log_mutex;
    std::lock_guard lock(log_mutex);
    std::cerr << line << '\n';
}

void preflight(const fs::path& root) {
    if (::access(root.c_str(), W_OK | X_OK) < 0)
        throw std::system_error(errno, std::generic_category(), "recording directory permissions");
    auto available = fs::space(root).available;
    log_event({{"event", "preflight"}, {"free_bytes", available}, {"low_space", available < 128 * 1024 * 1024}});
    for (auto symbol : {"BTCUSDT", "ETHUSDT", "SOLUSDT"}) {
        fs::path latest;
        auto modified = fs::file_time_type::min();
        for (const auto& batch : fs::directory_iterator(root)) {
            if (batch.is_symlink() || !batch.is_directory()) continue;
            auto history = batch.path() / symbol;
            if (fs::is_symlink(history) || !fs::is_directory(history)) continue;
            auto time = fs::last_write_time(history);
            if (time > modified) {
                latest = history;
                modified = time;
            }
        }
        if (latest.empty()) continue;
        auto report = inspect_recording(latest, true);
        report["event"] = "previous_tail";
        report["batch"] = latest.parent_path().filename().string();
        report["symbol"] = symbol;
        log_event(std::move(report));
    }
}

CaptureLock::CaptureLock(const fs::path& root) {
    fs::create_directories(root);
    fd = ::open(root.c_str(), O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
    if (fd < 0) throw std::system_error(errno, std::generic_category(), "open recording root");
    if (::flock(fd, LOCK_EX | LOCK_NB) < 0) {
        int error = errno;
        ::close(fd);
        throw std::system_error(error, std::generic_category(), "recording root already locked");
    }
}

CaptureLock::~CaptureLock() { ::close(fd); }

} // namespace tick
