#include "market/features.hpp"
#include "recording/checkpoint.hpp"

namespace tick {
namespace json = boost::json;

std::string CheckpointTimer::capture(const Book& book, const json::object& view) {
    if (!book.valid || view.at("disposition") != "applied") return {};
    auto now = view.at("receive_ms").as_int64();
    if (connection == book.connection && round == book.sync_round && now - previous < 60'000)
        return {};
    previous = now;
    connection = book.connection;
    round = book.sync_round;
    return encode(book, view);
}

std::string CheckpointTimer::encode(const Book& book, json::object view) {
    if (!book.valid || !book.pending.empty() || !book.loaded)
        throw std::invalid_argument("checkpoint requires a synchronized book");
    // 原始消息只保存在录制文件中。
    view.erase("raw");
    json::array recent;
    for (const auto& [record, batch] : book.recent)
        recent.emplace_back(json::array{record, batch.first, batch.last, batch.event_ms,
                                        known_levels(batch.bids), known_levels(batch.asks)});
    json::object state{
        {"format", 1}, {"view", std::move(view)}, {"window", known_levels(book.window.samples)},
        {"bids", known_levels(book.bids)},
        {"asks", known_levels(book.asks)}, {"bid_floor", book.bid_floor},
        {"ask_ceiling", book.ask_ceiling}, {"recent", std::move(recent)}};
    // 补深响应可以比流快。定位到其后时也必须等下一批实际增量追平。
    if (book.refresh)
        state["refresh"] = json::object{{"last", book.refresh->last}, {"bids", known_levels(book.refresh->bids)},
                                         {"asks", known_levels(book.refresh->asks)}};
    return json::serialize(state);
}

static void restore_levels(auto& levels, const json::value& value) {
    for (const auto& row : value.as_array()) {
        const auto& pair = row.as_array();
        auto price = pair.at(0).as_int64(), quantity = pair.at(1).as_int64();
        if (price <= 0 || quantity < 0) throw std::invalid_argument("invalid checkpoint level");
        levels.insert(levels.end(), Level{price, quantity});
    }
}

Book CheckpointTimer::restore(const json::object& state) {
    const auto& view = state.at("view").as_object();
    if (state.at("format") != 1 || !view.at("valid").as_bool() ||
        view.at("feature_version") != feature_version)
        throw std::invalid_argument("incompatible checkpoint");
    Book book;
    book.valid = book.loaded = true;
    book.reason.clear();
    book.last = book.cursor = view.at("L").as_int64();
    book.version = view.at("version").as_int64();
    book.connection = view.at("active_connection").as_int64();
    book.sync_round = view.at("sync_round").as_int64();
    book.last_trusted_record = view.at("last_trusted_record").as_int64();
    book.gap_count = view.at("gap_count").as_int64();
    book.feature_event_ms = view.at("feature_event_ms").as_int64();
    book.time_reversed = view.at("time_reversed").as_bool();
    for (const auto& row : state.at("window").as_array()) {
        auto event_ms = row.at(0).as_int64(), spread = row.at(1).as_int64();
        if (event_ms < 0 || event_ms > book.feature_event_ms || spread < 0 ||
            (!book.window.samples.empty() && event_ms <= book.window.samples.back().first))
            throw std::invalid_argument("invalid checkpoint window");
        book.window.observe(event_ms, spread);
    }
    if ((!book.window.samples.empty() && book.window.samples.back().first != book.feature_event_ms) ||
        (view.at("avg_spread_60s").is_null() != !book.window.mean()))
        throw std::invalid_argument("incomplete checkpoint window");
    book.bid_floor = state.at("bid_floor").as_int64();
    book.ask_ceiling = state.at("ask_ceiling").as_int64();
    restore_levels(book.bids, state.at("bids"));
    restore_levels(book.asks, state.at("asks"));
    if (auto candidate = state.if_contains("refresh")) {
        auto& refresh = book.refresh.emplace();
        refresh.last = candidate->at("last").as_int64();
        if (refresh.last < book.last) throw std::invalid_argument("stale checkpoint refresh");
        restore_levels(refresh.bids, candidate->at("bids"));
        restore_levels(refresh.asks, candidate->at("asks"));
    }
    for (const auto& row : view.at("gaps").as_array()) {
        const auto& gap = row.as_object();
        book.gaps.push_back({gap.at("first").as_int64(), gap.at("last").as_int64(),
                             gap.at("record").as_int64(), gap.at("receive_ms").as_int64(),
                             gap.at("last_trusted_record").as_int64(), gap.at("L").as_int64(),
                             gap.at("recovered_record").as_int64()});
    }
    for (const auto& row : state.at("recent").as_array()) {
        const auto& fields = row.as_array();
        Batch batch;
        batch.first = fields.at(1).as_int64();
        batch.last = fields.at(2).as_int64();
        batch.event_ms = fields.at(3).as_int64();
        restore_levels(batch.bids, fields.at(4));
        restore_levels(batch.asks, fields.at(5));
        book.recent_levels += batch.level_count();
        if (book.recent.size() >= 128 || book.recent_levels > 32768)
            throw std::invalid_argument("checkpoint duplicate history too large");
        book.recent.emplace_back(fields.at(0).as_int64(), std::move(batch));
    }
    return book;
}

} // namespace tick
