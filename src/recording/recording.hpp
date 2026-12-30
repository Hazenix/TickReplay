#pragma once

#include "feed/decoder.hpp"
#include <filesystem>
#include <fstream>
#include <functional>

namespace tick {

struct Header {
    Instrument instrument;
    std::string batch, source;
};

class Recorder {
public:
    Recorder(std::filesystem::path dir, Instrument instrument, std::string batch, std::string source);
    void append(const Message&);
    void confirm(Number record);
    void finish();

private:
    std::filesystem::path dir;
    Header header;
    std::ofstream data, index;
    Number last = 0, processed = 0;
};

using Visitor = std::function<void(const Header&, const Message&)>;
void read_recording(const std::filesystem::path& dir, const Visitor&);
boost::json::object recorded_view(Book&, const Header&, const Message&);
int record_command(int argc, char** argv);

} // namespace tick
