#include "recording/checkpoint.hpp"
#include "recording/queue.hpp"
#include "recording/recording.hpp"
#include <chrono>
#include <iostream>
#include <poll.h>
#include <unistd.h>

namespace tick {

int record_command(int argc, char** argv) {
    using namespace std::chrono;
    Book book;
    bool replay = std::string_view(argv[1]) == "replay";
    bool all_levels = replay && argc == 4 && std::string_view(argv[3]) == "--known";
    auto publish = [&](const Header& header, const Message& msg) {
        auto view = recorded_view(book, header, msg);
        if (all_levels) {
            view["known_bids"] = book.valid ? known_levels(book.bids) : boost::json::array{};
            view["known_asks"] = book.valid ? known_levels(book.asks) : boost::json::array{};
        }
        std::cout << boost::json::serialize(view) << std::endl;
        return view;
    };
    if (replay) {
        if (argc != 3 && !all_levels) throw std::invalid_argument("usage: replay DIR [--known]");
        read_recording(argv[2], publish);
        return 0;
    }
    SegmentLimits limits;
    Number omit_market = 0, omit_disk = 0;
    size_t market_lag = 0, disk_lag = 0, result_lag = 0, result_limit = 4096;
    while (argc >= 5 && std::string_view(argv[argc-2]).starts_with("--")) {
        std::string_view key = argv[argc-2];
        auto lag = units(argv[argc-1], "1");
        if (key == "--lag-market") market_lag = lag;
        else if (key == "--lag-disk") disk_lag = lag;
        else if (key == "--lag-result") result_lag = lag;
        else if (key == "--result-limit") result_limit = lag;
        else if (key == "--omit-market") omit_market = lag;
        else if (key == "--omit-disk") omit_disk = lag;
        else if (key == "--segment-bytes") limits.bytes = lag;
        else if (key == "--segment-ms") limits.duration_ms = lag;
        else if (key == "--wait-ms") limits.wait_ms = lag;
        else throw std::invalid_argument("unknown record option");
        argc -= 2;
    }
    if (argc != 3 && argc != 4 && argc != 6)
        throw std::invalid_argument("usage: record DIR [SYMBOL [TICK STEP]]");
    Instrument instrument;
    if (argc >= 4) instrument.symbol = argv[3];
    if (argc == 6) {
        instrument.tick = argv[4];
        instrument.step = argv[5];
    }
    Header header{instrument, std::to_string(system_clock::now().time_since_epoch().count()), "synthetic"};
    Recorder recorder(argv[2], instrument, header.batch, header.source, limits);
    auto start = steady_clock::now();
    auto now = [&] { return duration_cast<milliseconds>(steady_clock::now() - start).count(); };
    MessageQueue market, disk;
    CheckpointTimer timer;
    std::deque<std::pair<Number, std::string>> results;
    auto drain = [&] {
        while (disk.size() > disk_lag) {
            auto msg = disk.pop();
            recorder.append(*msg, msg->record != omit_disk);
        }
        while (market.size() > market_lag) {
            auto msg = market.pop();
            auto view = publish(header, *msg);
            if (msg->record != omit_market && results.size() < result_limit)
                results.emplace_back(msg->record, timer.capture(book, view));
        }
        while (results.size() > result_lag) {
            recorder.confirm(results.front().first, std::move(results.front().second));
            results.pop_front();
        }
    };
    Number record = 0;
    auto consume = [&](std::string_view line) {
        auto msg = parse_line(line, ++record);
        msg.mono_ms = now();
        auto shared = std::make_shared<const Message>(std::move(msg));
        bool writing = disk.push(shared);
        bool processing = market.push(shared);
        if (!writing || !processing) throw std::runtime_error("synthetic queue full");
        drain();
    };
    // 静默时也要轮转，半行输入不能阻塞定时封存。
    pollfd input{STDIN_FILENO, POLLIN, 0};
    std::string pending;
    for (;;) {
        recorder.poll(now());
        int ready = ::poll(&input, 1, 50);
        if (!ready || (ready < 0 && errno == EINTR)) continue;
        if (ready < 0) throw std::system_error(errno, std::generic_category(), "poll");
        char buffer[65536];
        auto size = ::read(STDIN_FILENO, buffer, sizeof(buffer));
        if (size < 0 && errno == EINTR) continue;
        if (size < 0) throw std::system_error(errno, std::generic_category(), "read");
        if (!size) break;
        pending.append(buffer, size);
        size_t start_at = 0;
        for (auto end = pending.find('\n'); end != pending.npos; end = pending.find('\n', start_at)) {
            consume(std::string_view(pending).substr(start_at, end - start_at));
            start_at = end + 1;
        }
        pending.erase(0, start_at);
        if (pending.size() > 4 * 1024 * 1024) throw std::runtime_error("input line too large");
    }
    if (!pending.empty()) consume(pending);
    result_lag = market_lag = disk_lag = 0;
    drain();
    recorder.finish();
    return 0;
}

} // namespace tick
