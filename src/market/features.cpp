#include "market/features.hpp"

namespace tick {
namespace json = boost::json;

void add_features(json::object& view, const Book* book) {
    view.reserve(view.size() + 12);
    const auto& bids = view.at("bids").as_array();
    const auto& asks = view.at("asks").as_array();
    bool valid = view.at("valid").as_bool();
    json::object missing;
    auto empty = [&](const char* key, const char* reason) {
        view[key] = nullptr;
        missing[key] = reason;
    };
    view["feature_version"] = feature_version;
    view["feature_event_ms"] = book && valid ? json::value(book->feature_event_ms) : json::value(nullptr);
    view["time_reversed"] = book && book->time_reversed;
    view["warming"] = false;
    const char* error = nullptr;
    if (!valid) error = "invalid_book";
    else if (bids.empty() || asks.empty()) error = "missing_side";
    else if (asks[0].at(0).as_int64() < bids[0].at(0).as_int64()) error = "crossed_book";
    if (error) {
        for (auto key : {"mid_price", "mid_twice", "spread", "imbalance5", "avg_spread_60s"})
            empty(key, error);
    } else {
        auto buy = bids[0].at(0).as_int64(), sell = asks[0].at(0).as_int64();
        auto twice = uint64_t(buy) + uint64_t(sell);
        view["mid_twice"] = twice;
        view["mid_price"] = double(twice) / 2;
        view["spread"] = sell - buy;
        if (bids.size() < 5 || asks.size() < 5) {
            empty("imbalance5", "insufficient_depth");
        } else {
            __int128 bought = 0, sold = 0;
            for (size_t i = 0; i < 5; ++i) {
                bought += bids[i].at(1).as_int64();
                sold += asks[i].at(1).as_int64();
            }
            if (bought + sold == 0) empty("imbalance5", "zero_denominator");
            else view["imbalance5"] = double(bought - sold) / double(bought + sold);
        }
        if (!book) {
            empty("avg_spread_60s", "sample_only");
        } else if (auto mean = book->window.mean()) {
            view["avg_spread_60s"] = *mean;
        } else {
            view["warming"] = true;
            empty("avg_spread_60s", book->time_reversed ? "time_reversed" : "warming");
        }
    }
    view["feature_ready"] = missing.empty();
    view["feature_reasons"] = std::move(missing);
}

} // namespace tick
