#include "market/features.hpp"
#include "replay/csv.hpp"
#include <algorithm>
#include <charconv>
#include <fstream>
#include <sstream>

namespace tick {
namespace json = boost::json;

struct Sample {
    Number time;
    std::string id;
    std::map<Number, Number, std::greater<>> bids;
    std::map<Number, Number> asks;
};

static json::array depth(const auto& levels) {
    json::array out;
    for (const auto& [price, quantity] : levels) {
        if (out.size() == 10) break;
        out.emplace_back(json::array{price, quantity});
    }
    return out;
}

static bool identifier(std::string_view text) {
    return !text.empty() &&
           text.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_.-")
               == std::string_view::npos;
}

std::vector<json::object> read_csv(const std::string& file, const Instrument& instrument,
                                   std::string_view market, std::string_view zone, std::string_view unit) {
    if (zone != "UTC" || unit != "ms") throw std::invalid_argument("expected UTC ms");
    if (!identifier(instrument.symbol) || !identifier(market))
        throw std::invalid_argument("expected one symbol and market");
    std::ifstream input(file);
    if (!input) throw std::runtime_error("cannot open snapshot CSV");
    std::string line;
    std::getline(input, line);
    if (line.ends_with('\r')) line.pop_back();
    if (line != "market,time_ms,symbol,snapshot_id,side,price,quantity")
        throw std::invalid_argument("CSV line=1 L2 snapshots required, trades and candles cannot rebuild a book");
    std::map<std::string, size_t> groups;
    std::vector<Sample> samples;
    size_t row = 1;
    while (std::getline(input, line)) {
        ++row;
        try {
            if (line.ends_with('\r')) line.pop_back();
            std::istringstream fields(line);
            std::string venue, time, symbol, id, side, price, quantity;
            for (auto field : {&venue, &time, &symbol, &id, &side, &price, &quantity}) {
                if (!std::getline(fields, *field, ',')) throw std::invalid_argument("missing column");
                if (field->size() >= 2 && field->front() == '"' && field->back() == '"')
                    *field = field->substr(1, field->size() - 2);
                if (field->empty()) throw std::invalid_argument("empty column");
            }
            if (!fields.eof()) throw std::invalid_argument("extra column");
            if (venue != market) throw std::invalid_argument("unexpected market");
            if (side != "bid" && side != "ask") throw std::invalid_argument("expected bid or ask");
            if (!identifier(symbol) || !identifier(id))
                throw std::invalid_argument("invalid symbol or snapshot_id");
            if (symbol != instrument.symbol) continue;

            Number timestamp;
            auto end = time.data() + time.size();
            auto parsed = std::from_chars(time.data(), end, timestamp);
            if (parsed.ec != std::errc{} || parsed.ptr != end || timestamp < 0)
                throw std::invalid_argument("expected timestamp in UTC ms");
            auto [group, inserted] = groups.emplace(id, samples.size());
            if (inserted) samples.push_back({timestamp, id, {}, {}});
            auto& sample = samples[group->second];
            if (sample.time != timestamp) throw std::invalid_argument("inconsistent snapshot time");
            auto ticks = units(price, instrument.tick);
            auto lots = units(quantity, instrument.step);
            if (!ticks || !lots) throw std::invalid_argument("expected positive price and quantity");
            bool unique = side == "bid" ? sample.bids.emplace(ticks, lots).second
                                        : sample.asks.emplace(ticks, lots).second;
            if (!unique) throw std::invalid_argument("duplicate price level");
        } catch (const std::exception& error) {
            throw std::runtime_error("CSV line=" + std::to_string(row) + " " + error.what());
        }
    }
    if (input.bad()) throw std::runtime_error("CSV read failed");
    if (samples.empty()) throw std::invalid_argument("no snapshots for selected symbol");
    std::stable_sort(samples.begin(), samples.end(), [](const Sample& left, const Sample& right) {
        return left.time < right.time;
    });
    std::vector<json::object> views;
    for (const auto& sample : samples) {
        views.push_back({{"source", "external_snapshot"}, {"incremental", false}, {"market", market},
                         {"symbol", instrument.symbol}, {"tick", instrument.tick}, {"step", instrument.step},
                         {"sample_ms", sample.time}, {"snapshot_id", sample.id}, {"valid", true},
                         {"bids", depth(sample.bids)}, {"asks", depth(sample.asks)}});
        add_features(views.back(), nullptr);
    }
    return views;
}

} // namespace tick
