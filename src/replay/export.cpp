#include "replay/export.hpp"
#include "recording/recording.hpp"
#include "replay/fault.hpp"
#include <unistd.h>

namespace tick {
namespace {
namespace fs = std::filesystem;
namespace json = boost::json;

std::string cell(const json::value& value) {
    if (value.is_null()) return {};
    auto text = value.is_string() ? std::string(value.as_string()) : json::serialize(value);
    if (value.is_string()) {
        auto first = text.find_first_not_of(" \t\r\n");
        if (first != text.npos && std::string_view("=+-@").find(text[first]) != text.npos)
            text.insert(0, 1, '\'');
    }
    if (text.find_first_of("\",\r\n") == text.npos) return text;
    std::string quoted = "\"";
    for (auto ch : text) {
        if (ch == '"') quoted += '"';
        quoted += ch;
    }
    return quoted + '"';
}

struct ResultFile {
    std::string temp;
    int fd;

    ResultFile(const fs::path& source, const fs::path& output) {
        if (output.extension() != ".csv" || fs::exists(output))
            throw std::invalid_argument("expected a new .csv file");
        auto parent = fs::canonical(fs::absolute(output).parent_path());
        for (auto dir = parent; dir != dir.root_path(); dir = dir.parent_path())
            if (fs::equivalent(dir, source))
                throw std::invalid_argument("results must be outside recording");
        temp = (parent / ".export.XXXXXX").string();
        fd = ::mkstemp(temp.data());
        if (fd < 0) throw std::system_error(errno, std::generic_category(), "create export");
    }

    ~ResultFile() {
        ::close(fd);
        ::unlink(temp.c_str());
    }

    void write(std::string line) const {
        line += "\r\n";
        for (std::size_t offset = 0; offset < line.size();) {
            auto size = ::write(fd, line.data() + offset, line.size() - offset);
            if (size < 0 && errno == EINTR) continue;
            if (size <= 0) throw std::system_error(errno, std::generic_category(), "write export");
            offset += size;
        }
    }

    void publish(const fs::path& output) const {
        // 完整写入后才发布。并发创建同名结果时禁止覆盖。
        if (::fsync(fd) || ::link(temp.c_str(), output.c_str()))
            throw std::system_error(errno, std::generic_category(), "publish export");
    }
};

std::vector<std::string> columns() {
    std::vector<std::string> names{
        "source", "symbol", "batch", "tick", "step", "path", "simulated", "source_record",
        "source_receive_ms", "delivery", "virtual_ms", "action", "injected_loss", "snapshot_origin",
        "record", "receive_ms", "event_ms", "connection", "round", "type",
        "U", "u", "L", "active_connection", "sync_round", "version", "last_trusted_record",
        "valid", "reason", "disposition", "gap_count", "gap_first", "gap_last", "gap_open",
        "recording_gap_first", "recording_gap_last", "bid_coverage", "ask_coverage", "feature_version", "feature_event_ms", "feature_ready",
        "warming", "time_reversed", "feature_reasons", "mid_price", "mid_twice", "spread",
        "imbalance5", "avg_spread_60s"
    };
    for (std::string side : {"bid", "ask"})
        for (int level = 1; level <= 10; ++level)
            for (auto field : {"_price_", "_qty_"}) names.push_back(side + field + std::to_string(level));
    names.push_back("recording_gap_reason");
    return names;
}

void write_row(const ResultFile& output, json::object view) {
    view.reserve(view.size() + 44);
    const auto& type = view.at("type");
    bool unresolved = view.at("disposition") == "invalid" || (view.at("disposition") == "stale" &&
        (!view.contains("action") || (view.at("action") != "delay" && view.at("action") != "reorder")));
    if (type != "delta" || unresolved) view["event_ms"] = nullptr;
    if ((type != "delta" && type != "snapshot") || unresolved) {
        view["U"] = nullptr;
        view["u"] = nullptr;
    }
    const auto& gaps = view.at("gaps").as_array();
    if (!gaps.empty()) {
        const auto& last = gaps.back();
        view["gap_first"] = last.at("first");
        view["gap_last"] = last.at("last");
        view["gap_open"] = last.at("recovered_record") == 0;
    }
    for (std::string side : {"bid", "ask"}) {
        const auto& levels = view.at(side + "s").as_array();
        for (std::size_t i = 0; i < levels.size(); ++i) {
            view[side + "_price_" + std::to_string(i + 1)] = levels[i].at(0);
            view[side + "_qty_" + std::to_string(i + 1)] = levels[i].at(1);
        }
    }
    static const auto names = columns();
    std::string line;
    for (const auto& field : names) {
        if (field != names.front()) line += ',';
        if (auto value = view.if_contains(field)) line += cell(*value);
    }
    output.write(std::move(line));
}

void authorize(std::string_view source, bool approved) {
    if (source != "synthetic" && source != "mock" && !approved)
        throw std::invalid_argument("market data export requires --authorized-export");
}

} // namespace

int export_command(int argc, char** argv) {
    bool approved = std::string_view(argv[argc - 1]) == "--authorized-export";
    if (approved) --argc;
    if (argc < 6) throw std::invalid_argument("usage: export OUT.csv replay DIR SYMBOL [--from MS] [--to MS]");
    ResultFile output(argv[4], argv[2]);
    std::string header;
    for (const auto& field : columns()) {
        if (!header.empty()) header += ',';
        header += field;
    }
    output.write(header);
    Number count = 0;
    if (std::string_view(argv[3]) == "replay") {
        require_one_symbol(argv[5]);
        Number from = 0, to = std::numeric_limits<Number>::max();
        for (int i = 6; i < argc; ++i) {
            std::string_view key = argv[i];
            if (++i >= argc) throw std::invalid_argument("missing export option value");
            if (key == "--from") from = units(argv[i], "1");
            else if (key == "--to") to = units(argv[i], "1");
            else throw std::invalid_argument("invalid export option");
        }
        Book book;
        read_recording(argv[4], [&](const Header& meta, const Message& msg) {
            authorize(meta.source, approved);
            if (meta.instrument.symbol != argv[5]) throw std::invalid_argument("wrong export symbol");
            if (msg.receive_ms > to) return;
            auto view = recorded_view(book, meta, msg);
            if (msg.receive_ms < from) return;
            view["path"] = "replay";
            view["simulated"] = false;
            view["source_record"] = msg.record;
            view["source_receive_ms"] = msg.receive_ms;
            write_row(output, std::move(view));
            ++count;
        });
    } else if (std::string_view(argv[3]) == "fault") {
        auto plan = fault_plan(argc - 2, argv + 2);
        json::object queued;
        run_fault(plan, [&](const json::object& event) {
            if (event.at("kind") != "event") return;
            authorize(event.at("source").as_string(), approved);
            if (event.at("action") == "queued") queued = event.at("normal").as_object();
            auto row = [&](bool simulated) {
                auto path = simulated ? "fault" : "normal";
                auto view = event.at(path).as_object();
                view["path"] = path;
                view["simulated"] = simulated;
                for (auto key : {"source", "batch", "source_record", "source_receive_ms",
                                 "virtual_ms", "action", "snapshot_origin"})
                    view[key] = event.at(key);
                if (simulated) {
                    view["delivery"] = event.at("delivery");
                    // 旧轮次在解码前已丢弃，延迟交付的原始区间由当时的对照路提供。
                    if (event.at("action") == "delay" || event.at("action") == "reorder")
                        for (auto key : {"event_ms", "U", "u"}) view[key] = queued.at(key);
                }
                view["injected_loss"] = event.at("action") == "drop";
                write_row(output, std::move(view));
                ++count;
            };
            if (event.at("normal_advanced").as_bool()) row(false);
            if (!event.at("delivery").is_null()) row(true);
        });
    } else {
        throw std::invalid_argument("unsupported export mode");
    }
    if (!count) throw std::invalid_argument("no verified records in requested range");
    output.publish(argv[2]);
    return 0;
}

} // namespace tick
