#include "app/service.hpp"
#include "recording/recording.hpp"
#include <algorithm>
#include <atomic>
#include <charconv>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <fcntl.h>
#include <limits>
#include <memory>
#include <mutex>
#include <thread>
#include <sys/file.h>
#include <unistd.h>

namespace tick {
namespace fs = std::filesystem;

namespace {
struct EventQueue {
    std::mutex mutex;
    std::condition_variable changed;
    std::deque<std::string> pending;
    size_t bytes = 0;
    std::atomic<size_t> dropped{0};
    bool stopping = false;

    void write_events() {
        std::unique_lock lock(mutex);
        for (;;) {
            changed.wait(lock, [&] { return stopping || !pending.empty(); });
            if (pending.empty()) return;
            // 保留队首直到写完。其他线程只向队尾追加，绝不持锁等待 stderr。
            std::string_view remaining = pending.front();
            lock.unlock();
            while (!remaining.empty()) {
                auto count = ::write(STDERR_FILENO, remaining.data(), remaining.size());
                if (count < 0 && errno == EINTR) continue;
                if (count <= 0) {
                    ++dropped;
                    break;
                }
                remaining.remove_prefix(count);
            }
            lock.lock();
            bytes -= pending.front().size();
            pending.pop_front();
            if (pending.empty()) changed.notify_all();
        }
    }
};

struct EventWriter {
    std::shared_ptr<EventQueue> queue = std::make_shared<EventQueue>();
    std::thread worker{[events = queue] { events->write_events(); }};

    ~EventWriter() {
        // 管道或日志盘一直阻塞时，进程仍须有界退出。工作线程保有独立队列的生命周期。
        std::unique_lock lock(queue->mutex);
        queue->stopping = true;
        queue->changed.notify_one();
        bool drained = queue->changed.wait_for(lock, std::chrono::milliseconds(100),
                                               [&] { return queue->pending.empty(); });
        lock.unlock();
        if (drained) worker.join();
        else worker.detach();
    }
};

EventQueue& event_queue() {
    static EventWriter writer;
    return *writer.queue;
}
} // namespace

void log_event(boost::json::object event) {
    using namespace std::chrono;
    auto& queue = event_queue();
    auto dropped = queue.dropped.exchange(0);
    if (dropped) event["dropped_logs"] = dropped;
    event["utc_ms"] = duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
    auto line = boost::json::serialize(event) + '\n';
    std::lock_guard lock(queue.mutex);
    if (queue.pending.size() >= 256 || queue.bytes + line.size() > 1024 * 1024) {
        queue.dropped += dropped + 1;
        return;
    }
    queue.bytes += line.size();
    queue.pending.push_back(std::move(line));
    queue.changed.notify_one();
}

void flush_timeout_events() {
    auto& queue = event_queue();
    std::unique_lock lock(queue.mutex);
    queue.changed.wait_for(lock, std::chrono::milliseconds(20), [&] { return queue.pending.empty(); });
}

std::string preflight(const fs::path& root) {
    if (::access(root.c_str(), W_OK | X_OK) < 0)
        throw std::system_error(errno, std::generic_category(), "recording directory permissions");
    auto available = fs::space(root).available;
    log_event({{"event", "preflight"}, {"free_bytes", available}, {"low_space", available < 128 * 1024 * 1024}});
    // 持有采集锁时分配递增批次。修复旧索引会改目录时间，系统时钟也可能回拨。
    struct Previous {
        const char* symbol;
        uint64_t number = 0;
        fs::path path{};
    } previous[] = {{"BTCUSDT"}, {"ETHUSDT"}, {"SOLUSDT"}};
    uint64_t next = std::chrono::system_clock::now().time_since_epoch().count();
    for (const auto& batch : fs::directory_iterator(root)) {
        if (batch.is_symlink() || !batch.is_directory()) continue;
        auto name = batch.path().filename().string();
        uint64_t id;
        auto [end, error] = std::from_chars(name.data(), name.data() + name.size(), id);
        if (error != std::errc{} || end != name.data() + name.size()) continue;
        if (id == std::numeric_limits<uint64_t>::max()) throw std::overflow_error("batch ID exhausted");
        next = std::max(next, id + 1);
        for (auto& last : previous) {
            if (!last.path.empty() && id <= last.number) continue;
            auto history = batch.path() / last.symbol;
            if (fs::is_symlink(history) || !fs::is_directory(history)) continue;
            last.number = id;
            last.path = history;
        }
    }
    for (const auto& last : previous) {
        if (last.path.empty()) continue;
        auto report = inspect_recording(last.path, true);
        report["event"] = "previous_tail";
        report["batch"] = last.path.parent_path().filename().string();
        report["symbol"] = last.symbol;
        log_event(std::move(report));
    }
    return std::to_string(next);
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
