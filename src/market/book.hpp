#pragma once

#include <cstdint>
#include <optional>
#include <map>
#include <deque>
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
    std::size_t level_count() const { return bids.size() + asks.size(); }
    bool operator==(const Batch&) const = default;
};

struct Gap {
    Number first, last, record, receive_ms, last_trusted_record, previous_last;
    Number recovered_record = 0;
};

struct SpreadWindow {
    std::deque<std::pair<Number, Number>> samples;
    __int128 weighted = 0;
    void observe(Number event_ms, Number spread);
    std::optional<double> mean() const;
};

struct Book {
    std::map<Number, Number, std::greater<>> bids;
    std::map<Number, Number> asks;
    Number last = 0, version = 0, last_trusted_record = 0;
    Number connection = 0, sync_round = 0;
    Number gap_count = 0, conflict_record = 0;
    std::deque<Gap> gaps;
    Number feature_event_ms = 0;
    bool time_reversed = false;
    SpreadWindow window;
    void reset_window();
    Number bid_floor = 0, ask_ceiling = 0;
    bool valid = false;
    std::string reason = "waiting_snapshot";

    std::vector<Level> top_bids() const;
    std::vector<Level> top_asks() const;
    bool accept(Number incoming_connection, Number incoming_round);
    std::string apply(Batch batch, Number record, Number receive_ms);
    void invalidate(std::string error);

private:
    friend class CheckpointTimer;
    struct Refresh {
        Number last;
        decltype(Book::bids) bids;
        decltype(Book::asks) asks;
    };
    std::optional<Refresh> refresh;
    void extend_depth(const Batch& delta);
    bool loaded = false;
    Number cursor = 0;
    std::vector<Batch> pending;
    std::size_t pending_levels = 0, recent_levels = 0;
    std::deque<std::pair<Number, Batch>> recent;
    bool conflicting(const Batch& batch, Number record);
};

} // namespace tick
