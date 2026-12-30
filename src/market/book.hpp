#pragma once

#include <cstdint>
#include <map>
#include <string>
#include <utility>
#include <vector>

namespace tick {

using Number = std::int64_t;
using Level = std::pair<Number, Number>;

struct Batch {
    bool snapshot = false;
    Number first = 0, last = 0, event_ms = 0;
    std::vector<Level> bids, asks;
};

struct Book {
    std::map<Number, Number, std::greater<>> bids;
    std::map<Number, Number> asks;
    Number last = 0, version = 0;
    Number bid_floor = 0, ask_ceiling = 0;
    bool valid = false;
    std::string reason = "waiting_snapshot";

    std::vector<Level> top_bids() const;
    std::vector<Level> top_asks() const;
    void apply(Batch batch);
    void invalidate(std::string error);

private:
    bool loaded = false;
    std::vector<Batch> pending;
};

} // namespace tick
