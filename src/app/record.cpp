#include "recording/queue.hpp"
#include "recording/recording.hpp"
#include <chrono>
#include <iostream>

namespace tick {

int record_command(int argc, char** argv) {
    using namespace std::chrono;
    Book book;
    auto publish = [&](const Header& header, const Message& msg) {
        std::cout << boost::json::serialize(recorded_view(book, header, msg)) << std::endl;
    };
    if (std::string_view(argv[1]) == "replay") {
        if (argc != 3) throw std::invalid_argument("usage: replay DIR");
        read_recording(argv[2], publish);
        return 0;
    }
    size_t market_lag = 0, disk_lag = 0;
    while (argc >= 5 && std::string_view(argv[argc-2]).starts_with("--")) {
        std::string_view key = argv[argc-2];
        auto lag = units(argv[argc-1], "1");
        if (key == "--lag-market") market_lag = lag;
        else if (key == "--lag-disk") disk_lag = lag;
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
    Recorder recorder(argv[2], instrument, header.batch, header.source);
    auto start = steady_clock::now();
    MessageQueue market, disk;
    auto drain = [&] {
        while (disk.size() > disk_lag) recorder.append(*disk.pop());
        while (market.size() > market_lag) {
            auto msg = market.pop();
            publish(header, *msg);
            recorder.confirm(msg->record);
        }
    };
    Number record = 0;
    for (std::string line; std::getline(std::cin, line);) {
        auto msg = parse_line(line, ++record);
        msg.mono_ms = duration_cast<milliseconds>(steady_clock::now() - start).count();
        auto shared = std::make_shared<const Message>(std::move(msg));
        bool writing = disk.push(shared);
        bool processing = market.push(shared);
        if (!writing || !processing) throw std::runtime_error("synthetic queue full");
        drain();
    }
    market_lag = disk_lag = 0;
    drain();
    recorder.finish();
    return 0;
}

} // namespace tick
