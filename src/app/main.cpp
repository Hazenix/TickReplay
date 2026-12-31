#include "app/live.hpp"
#include "app/service.hpp"
#include "recording/recording.hpp"
#include "feed/decoder.hpp"
#include "replay/csv.hpp"
#include "replay/play.hpp"
#include "replay/fault.hpp"
#include "replay/export.hpp"
#include <iostream>
#include <csignal>

int main(int argc, char** argv) {
    using namespace tick;
    Number record = 0;
    const bool live = argc > 1 && std::string_view(argv[1]) == "live";
    if (live) std::signal(SIGPIPE, SIG_IGN);
    try {
#ifdef __linux__
        if (argc >= 5 && std::string_view(argv[argc - 2]) == "--managed-by" &&
            (std::string_view(argv[1]) == "play" || std::string_view(argv[1]) == "fault")) {
            limit_offline(argv[argc - 1]);
            argc -= 2;
        }
#endif
        if (argc > 1 && std::string_view(argv[1]) == "export") return export_command(argc, argv);
        if (argc > 1 && std::string_view(argv[1]) == "fault") return fault_command(argc, argv);
        if (live) return live_command(argc, argv);
        if (argc == 4 && std::string_view(argv[1]) == "seek") {
            std::cout << boost::json::serialize(seek_recording(argv[2], units(argv[3], "1"))) << '\n';
            return 0;
        }
        if (argc > 1 && std::string_view(argv[1]) == "play") return play_command(argc, argv);
        if (argc == 3 && std::string_view(argv[1]) == "reindex") {
            rebuild_index(argv[2]);
            return 0;
        }
        if (argc >= 3 && std::string_view(argv[1]) == "inspect") {
            Number begin = 0, end = 0;
            if (argc == 6 && std::string_view(argv[3]) == "--measure") {
                begin = units(argv[4], "1");
                end = units(argv[5], "1");
                if (begin < 1 || end < begin) throw std::invalid_argument("invalid measurement range");
            } else if (argc != 3) throw std::invalid_argument("inspect DIR [--measure FIRST LAST]");
            std::cout << boost::json::serialize(inspect_recording(argv[2], false, begin, end)) << '\n';
            return 0;
        }
        if (argc > 1 && (std::string_view(argv[1]) == "record" || std::string_view(argv[1]) == "replay"))
            return record_command(argc, argv);
        if ((argc == 2 || argc == 3 || argc == 5) && std::string_view(argv[1]) == "book") {
            Instrument instrument;
            if (argc >= 3) instrument.symbol = argv[2];
            if (argc == 5) {
                instrument.tick = argv[3];
                instrument.step = argv[4];
            }
            Book book;
            for (std::string line; std::getline(std::cin, line);) {
                auto message = parse_line(line, ++record);
                std::cout << boost::json::serialize(process(book, instrument, message)) << '\n';
            }
            return 0;
        }
        if (argc == 9 && std::string_view(argv[1]) == "csv") {
            Instrument instrument{argv[3], argv[7], argv[8]};
            for (const auto& view : read_csv(argv[2], instrument, argv[4], argv[5], argv[6]))
                std::cout << boost::json::serialize(view) << '\n';
            return 0;
        }
        std::cerr << "usage: tickreplay book [SYMBOL [TICK STEP]]\n"
                  << "       tickreplay csv FILE SYMBOL MARKET UTC ms TICK STEP\n";
    } catch (const std::exception& error) {
        if (live) {
            log_event({{"event", "live_failed"}, {"reason", error.what()}});
            return 1;
        }
        if (record) std::cerr << "record=" << record << " ";
        std::cerr << error.what() << '\n';
    }
    return 1;
}
