#pragma once

#include "feed/decoder.hpp"
#include <deque>
#include <filesystem>
#include <fstream>
#include <functional>
#include <memory>

namespace tick {

struct Header {
    Instrument instrument;
    std::string batch, source;
    std::shared_ptr<const Book> anchor;
    Number gap_first = 0, gap_last = 0;
    std::string gap_reason{};
};

struct SegmentLimits {
    Number bytes = 128 * 1024 * 1024;
    Number duration_ms = 300'000;
    Number wait_ms = 2'000;
};

class Recorder {
public:
    Recorder(std::filesystem::path dir, Instrument instrument, std::string batch, std::string source,
             SegmentLimits limits = {});
    Recorder(std::filesystem::path dir, Header header, const Message& next, const std::string& anchor,
             Number gap_first, Number since_ms, std::string reason);
    void append(const Message&, bool acknowledge_write = true);
    void confirm(Number record, std::string checkpoint = {});
    void poll(Number mono_ms);
    void finish();
    Number published() const { return sealed; }
    Number verified() const { return std::min(durable, processed); }

private:
    std::filesystem::path dir;
    Header header;
    std::ofstream data, index;
    SegmentLimits limits;
    struct Segment {
        Number first, last, time_ms;
    };
    std::deque<Segment> waiting;
    std::map<Number, std::string> checkpoints;
    Number first = 0, last = 0, started = 0, synced = 0;
    Number written = 0, durable = 0, processed = 0, sealed = 0;

    void flush(Number mono_ms);
    void rotate(Number mono_ms);
    void publish(Number mono_ms, bool done);
};

using Visitor = std::function<void(const Header&, const Message&)>;
boost::json::object seek_recording(const std::filesystem::path& dir, Number target_ms,
                                   Book* restored = nullptr);
void rebuild_index(const std::filesystem::path& dir);
boost::json::object inspect_recording(const std::filesystem::path& dir, bool tail_only = false,
                                      Number begin = 0, Number end = 0, boost::json::array* segments = nullptr);
void read_recording(const std::filesystem::path& dir, const Visitor&, Number begin = 1);
boost::json::object recorded_view(Book&, const Header&, const Message&);
int record_command(int argc, char** argv);

} // namespace tick
