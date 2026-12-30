#include "market/features.hpp"
#include "feed/decoder.hpp"
#include <charconv>
#include <limits>
#include <stdexcept>

namespace tick {
namespace json = boost::json;

static Number integer(std::string_view text) {
    Number value;
    auto end = text.data() + text.size();
    auto result = std::from_chars(text.data(), end, value);
    if (text.empty() || text.front() == '-' || result.ec != std::errc{} || result.ptr != end || value < 0)
        throw std::invalid_argument("invalid unsigned integer");
    return value;
}

Message parse_line(std::string_view line, Number record) {
    auto next = [&] {
        auto tab = line.find('\t');
        if (tab == line.npos) throw std::invalid_argument("expected receive_ms, connection, round, type, raw (TSV)");
        auto field = line.substr(0, tab);
        line.remove_prefix(tab + 1);
        return field;
    };
    return {record, integer(next()), integer(next()), integer(next()), std::string(next()), std::string(line)};
}

struct Decimal {
    Number digits;
    unsigned places;
};

static Decimal decimal(std::string_view text) {
    auto dot = text.find('.');
    if (dot == text.npos) return {integer(text), 0};
    if (!dot || dot + 1 == text.size()) throw std::invalid_argument("invalid decimal");
    auto whole = integer(text.substr(0, dot));
    auto fraction = text.substr(dot + 1);
    while (fraction.ends_with('0')) fraction.remove_suffix(1);
    if (fraction.size() > 18) throw std::invalid_argument("unsupported precision");
    __int128 digits = whole;
    for (char digit : fraction) {
        if (digit < '0' || digit > '9') throw std::invalid_argument("invalid decimal");
        digits = digits * 10 + digit - '0';
    }
    if (digits > std::numeric_limits<Number>::max()) throw std::invalid_argument("decimal overflow");
    return {Number(digits), unsigned(fraction.size())};
}

Number units(std::string_view text, std::string_view increment) {
    auto value = decimal(text);
    auto unit = decimal(increment);
    if (!unit.digits || value.places > unit.places) throw std::invalid_argument("invalid precision");
    __int128 scaled = value.digits;
    for (unsigned i = value.places; i < unit.places; ++i) scaled *= 10;
    if (scaled % unit.digits) throw std::invalid_argument("not a multiple of increment");
    if (scaled / unit.digits > std::numeric_limits<Number>::max())
        throw std::invalid_argument("fixed point overflow");
    return Number(scaled / unit.digits);
}

static std::vector<Level> levels(const json::value& input, const Instrument& instrument) {
    std::vector<Level> result;
    for (const auto& row : input.as_array()) {
        const auto& pair = row.as_array();
        if (pair.size() != 2) throw std::invalid_argument("expected [price, quantity]");
        auto price = units(pair[0].as_string(), instrument.tick);
        if (!price) throw std::invalid_argument("zero price");
        result.emplace_back(price, units(pair[1].as_string(), instrument.step));
    }
    return result;
}

static Batch decode(const Instrument& instrument, const Message& message) {
    auto parsed = json::parse(message.raw);
    const auto& obj = parsed.as_object();
    Batch batch;
    if (message.type == "snapshot") {
        batch.snapshot = true;
        batch.first = batch.last = obj.at("lastUpdateId").as_int64();
        batch.bids = levels(obj.at("bids"), instrument);
        batch.asks = levels(obj.at("asks"), instrument);
    } else if (message.type == "delta") {
        if (obj.at("e").as_string() != "depthUpdate" || obj.at("s").as_string() != instrument.symbol)
            throw std::invalid_argument("unexpected event or symbol");
        batch.first = obj.at("U").as_int64();
        batch.last = obj.at("u").as_int64();
        batch.event_ms = obj.at("E").as_int64();
        batch.bids = levels(obj.at("b"), instrument);
        batch.asks = levels(obj.at("a"), instrument);
    } else {
        throw std::invalid_argument("unknown message type");
    }
    if (batch.first < 0 || batch.last < batch.first || batch.event_ms < 0)
        throw std::invalid_argument("invalid update range or event time");
    return batch;
}

static json::array prices(const std::vector<Level>& levels) {
    json::array out;
    out.reserve(levels.size());
    for (const auto& [price, quantity] : levels) {
        auto& pair = out.emplace_back(json::array_kind).as_array();
        pair.reserve(2);
        pair.emplace_back(price);
        pair.emplace_back(quantity);
    }
    return out;
}

static const char* coverage(const std::vector<Level>& levels) {
    if (levels.empty()) return "missing";
    return levels.size() == 10 ? "full" : "partial";
}

json::object process(Book& book, const Instrument& instrument, const Message& message) {
    Batch batch;
    std::string disposition;
    try {
        if (!book.accept(message.connection, message.round)) {
            disposition = "stale";
        } else if (message.type == "disconnect") {
            book.invalidate(message.raw.empty() ? "disconnect" : message.raw);
            disposition = message.type;
        } else if (message.type == "connect" || message.type == "control") {
            disposition = message.type;
        } else {
            batch = decode(instrument, message);
            disposition = book.apply(std::move(batch), message.record, message.receive_ms);
        }
    } catch (const std::exception& error) {
        book.invalidate(error.what());
        disposition = "invalid";
    }
    return book_view(book, instrument, message, batch, disposition);
}

json::object book_view(const Book& book, const Instrument& instrument, const Message& message,
                       const Batch& batch, std::string_view disposition) {
    json::array gaps;
    for (const auto& gap : book.gaps)
        gaps.emplace_back(json::object{{"first", gap.first}, {"last", gap.last}, {"record", gap.record},
                                       {"receive_ms", gap.receive_ms}, {"last_trusted_record", gap.last_trusted_record},
                                       {"L", gap.previous_last}, {"recovered_record", gap.recovered_record}});
    auto bids = book.top_bids();
    auto asks = book.top_asks();
    json::object view{{"symbol", instrument.symbol}, {"tick", instrument.tick}, {"step", instrument.step},
            {"record", message.record}, {"receive_ms", message.receive_ms},
            {"connection", message.connection}, {"round", message.round}, {"type", message.type},
            {"active_connection", book.connection}, {"sync_round", book.sync_round},
            {"conflict_record", book.conflict_record},
            {"gap_count", book.gap_count}, {"gaps", std::move(gaps)},
            {"last_trusted_record", book.last_trusted_record}, {"disposition", disposition},
            {"U", batch.first}, {"u", batch.last}, {"event_ms", batch.event_ms},
            {"L", book.last}, {"version", book.version}, {"valid", book.valid}, {"reason", book.reason},
            {"bids", prices(bids)}, {"asks", prices(asks)},
            {"bid_coverage", coverage(bids)}, {"ask_coverage", coverage(asks)}};
    add_features(view, &book);
    return view;
}

} // namespace tick
