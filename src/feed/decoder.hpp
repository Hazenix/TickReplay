#pragma once

#include "market/book.hpp"
#include <boost/json.hpp>
#include <string_view>

namespace tick {

struct Instrument {
    std::string symbol = "BTCUSDT";
    std::string tick = "1", step = "1";
};

struct Message {
    Number record, receive_ms, connection, round;
    std::string type, raw;
    Number mono_ms = 0;
    Number ingress_us = 0; // 本进程测量排队耗时，录制仍采用单调毫秒偏移。
};

Number units(std::string_view text, std::string_view increment);
Message parse_line(std::string_view line, Number record);
boost::json::object book_view(const Book&, const Instrument&, const Message&, const Batch&, std::string_view disposition);
boost::json::object process(Book& book, const Instrument& instrument, const Message& message);

} // namespace tick
