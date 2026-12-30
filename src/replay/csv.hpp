#pragma once
#include "feed/decoder.hpp"

namespace tick {

std::vector<boost::json::object> read_csv(const std::string& file, const Instrument& instrument,
                                         std::string_view market, std::string_view zone, std::string_view unit);

} // namespace tick
