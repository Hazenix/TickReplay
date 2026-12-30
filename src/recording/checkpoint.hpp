#pragma once

#include "feed/decoder.hpp"

namespace tick {

// 常规检查点只在追平后的首次提交及其后每分钟产生。
class CheckpointTimer {
    Number previous = -1, connection = -1, round = -1;

public:
    std::string capture(const Book&, const boost::json::object& view);
    static std::string encode(const Book&, boost::json::object view);
    static Book restore(const boost::json::object& state);
};

boost::json::array known_levels(const auto& side) {
    boost::json::array values;
    for (auto [price, quantity] : side)
        values.emplace_back(boost::json::array{price, quantity});
    return values;
}

} // namespace tick
