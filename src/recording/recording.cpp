#include "market/features.hpp"
#include "recording/checkpoint.hpp"
#include "recording/recording.hpp"
#include <boost/crc.hpp>
#include <boost/endian/conversion.hpp>
#include <cstring>
#include <fcntl.h>
#include <unistd.h>

namespace tick {
namespace fs = std::filesystem;
namespace json = boost::json;
namespace {

constexpr size_t max_frame = 4 * 1024 * 1024;

void require(bool ok, const std::string& reason) {
    if (!ok) throw std::runtime_error(reason);
}

void sync_file(const fs::path& path) {
    int fd = ::open(path.c_str(), O_RDONLY);
    if (fd < 0) throw std::system_error(errno, std::generic_category(), path.string());
    int result = ::fsync(fd), error = errno;
    ::close(fd);
    if (result < 0) throw std::system_error(error, std::generic_category(), path.string());
}

std::ofstream create(const fs::path& path) {
    std::ofstream out(path, std::ios::binary);
    out.exceptions(std::ios::badbit | std::ios::failbit);
    return out;
}

void atomic_write(const fs::path& path, const std::string& bytes) {
    auto tmp = path.string() + ".tmp.XXXXXX";
    int fd = ::mkstemp(tmp.data());
    if (fd < 0) throw std::system_error(errno, std::generic_category(), path.string());
    size_t written = 0;
    while (written < bytes.size()) {
        auto count = ::write(fd, bytes.data() + written, bytes.size() - written);
        if (count < 0 && errno == EINTR) continue;
        if (count <= 0) break;
        written += count;
    }
    bool failed = written != bytes.size() || ::fsync(fd) < 0;
    auto error = errno;
    if (::close(fd) < 0 && !failed) {
        error = errno;
        failed = true;
    }
    if (failed) {
        ::unlink(tmp.c_str());
        throw std::system_error(error, std::generic_category(), path.string());
    }
    fs::rename(tmp, path);
    sync_file(path.parent_path());
}

template<class T>
std::string pack(T value) {
    value = boost::endian::native_to_little(value);
    return {reinterpret_cast<const char*>(&value), sizeof(value)};
}

template<class T>
T take(std::string_view& bytes) {
    require(bytes.size() >= sizeof(T), "short field");
    T value;
    std::memcpy(&value, bytes.data(), sizeof(T));
    bytes.remove_prefix(sizeof(T));
    return boost::endian::little_to_native(value);
}

uint32_t crc(std::string_view bytes) {
    boost::crc_optimal<32, 0x1EDC6F41, 0xFFFFFFFF, 0xFFFFFFFF, true, true> checksum;
    checksum.process_bytes(bytes.data(), bytes.size());
    return checksum.checksum();
}

std::string frame(const std::string& payload) {
    require(payload.size() <= max_frame, "frame too large");
    return pack(uint32_t(payload.size())) + payload + pack(crc(payload));
}

std::string read_frame(std::ifstream& in, std::uintmax_t end) {
    char len[4];
    require(bool(in.read(len, 4)), "truncated length");
    std::string_view field(len, 4);
    auto size = take<uint32_t>(field);
    require(size <= max_frame, "frame too large");
    require(std::uintmax_t(in.tellg()) + size + 4 <= end, "truncated frame");
    std::string payload(size, '\0');
    require(bool(in.read(payload.data(), size) && in.read(len, 4)), "truncated frame");
    field = {len, 4};
    require(crc(payload) == take<uint32_t>(field), "CRC32C mismatch");
    return payload;
}

json::object metadata(const Header& header) {
    return {{"symbol", header.instrument.symbol}, {"tick", header.instrument.tick},
            {"step", header.instrument.step}, {"source", header.source}, {"batch", header.batch},
            {"parser", 1}, {"unit", "ms"}, {"version", 1}};
}

Header parse_header(const json::object& obj) {
    require(obj.at("version") == 1 && obj.at("parser") == 1 && obj.at("unit") == "ms",
            "unsupported format or parser");
    auto field = [&](const char* name) { return std::string(obj.at(name).as_string()); };
    return {{field("symbol"), field("tick"), field("step")}, field("batch"), field("source")};
}

std::string index_entry(const Message& msg, Number offset) {
    return pack(msg.receive_ms) + pack(msg.record) + pack(offset);
}

Message decode_record(std::string_view bytes) {
    Message msg;
    msg.record = take<Number>(bytes);
    msg.receive_ms = take<Number>(bytes);
    msg.connection = take<Number>(bytes);
    msg.round = take<Number>(bytes);
    msg.mono_ms = take<Number>(bytes);
    auto size = take<uint8_t>(bytes);
    require(size && bytes.size() >= size, "bad type length");
    msg.type = bytes.substr(0, size);
    msg.raw = bytes.substr(size);
    return msg;
}

fs::path file_for(const fs::path& dir, Number first, const char* suffix) {
    return dir / (std::to_string(first) + suffix);
}

constexpr size_t entry_bytes = 3 * sizeof(Number);

std::string read_index(const fs::path& dir, Number first, Number verified) {
    if (first > verified) return {};
    auto path = file_for(dir, first, ".idx");
    auto count = size_t(verified - first + 1);
    require(count <= fs::file_size(path) / entry_bytes && count <= 4'000'000, "bad index size");
    std::ifstream index(path, std::ios::binary);
    std::string contents(count * entry_bytes, '\0');
    require(bool(index.read(contents.data(), contents.size())), "truncated index");
    return contents;
}

void scan(const fs::path& dir, const Header& header, Number first, Number last,
          const Visitor& visit, bool complete = true, std::string* rebuilt = nullptr, Number begin = 0) {
    auto path = file_for(dir, first, ".bin");
    auto end = fs::file_size(path);
    std::ifstream in(path, std::ios::binary), index(file_for(dir, first, ".idx"), std::ios::binary);
    char magic[4];
    require(in.read(magic, 4) && std::string_view(magic, 4) == "TR01", "unsupported recording version");
    auto stored = json::parse(read_frame(in, end)).as_object();
    auto expected = metadata(header);
    // 未知精度时先存原始帧，精度由随后校验通过的同批封存清单提供。
    if (stored.if_contains("metadata_pending") && stored.at("metadata_pending") == true &&
        (header.source == "mock" || header.source == "binance_spot")) {
        expected["metadata_pending"] = true;
        expected["tick"] = expected["step"] = "";
    }
    require(stored == expected, "segment header mismatch");
    if (begin > first) {
        auto position = (begin - first) * entry_bytes;
        index.seekg(position + 2 * sizeof(Number));
        char bytes[sizeof(Number)];
        require(bool(index.read(bytes, sizeof(bytes))), "missing index offset");
        std::string_view offset(bytes, sizeof(bytes));
        in.seekg(take<Number>(offset));
        index.seekg(position);
    }
    for (Number n = std::max(first, begin); n <= last; ++n) {
        auto offset = in.tellg();
        Message msg;
        try {
            msg = decode_record(read_frame(in, end));
            require(msg.record == n, "non-contiguous record");
            auto expected = index_entry(msg, offset);
            if (rebuilt) {
                rebuilt->append(expected);
            } else {
                std::string actual(expected.size(), '\0');
                require(index.read(actual.data(), actual.size()) && actual == expected, "bad index");
            }
        } catch (const std::exception& error) {
            throw std::runtime_error("record=" + std::to_string(n) + " offset=" +
                                     std::to_string(offset) + " " + error.what());
        }
        if (visit) visit(header, msg);
    }
    if (complete) require(in.peek() == EOF && (rebuilt || index.peek() == EOF), "unexpected segment tail");
}

void save_status(const fs::path& dir, const Header& header, Number first, Number last,
                 Number durable, Number processed, std::string_view status, json::array checkpoints = {},
                 Number unknown_from_ms = -1) {
    auto info = metadata(header);
    info["first"] = first;
    info["last"] = last;
    info["durable"] = std::min(durable, last);
    info["processed"] = std::min(processed, last);
    auto verified = std::min({durable, processed, last});
    info["verified"] = verified;
    info["status"] = status;
    if (verified < last) info["unknown"] = json::array{std::max(first, verified + 1), last};
    if (unknown_from_ms >= 0) info["unknown_from_ms"] = unknown_from_ms;
    auto sealed = status == "complete" || status == "partial";
    if (sealed) {
        info["checkpoints"] = std::move(checkpoints);
        info["index_crc32c"] = crc(read_index(dir, first, verified));
    }
    info["crc32c"] = crc(json::serialize(info));
    atomic_write(file_for(dir, first, sealed ? ".json" : ".progress"), json::serialize(info));
}

json::object load_status(const fs::path& path) {
    require(fs::is_regular_file(path) && fs::file_size(path) <= max_frame, "missing sealed manifest");
    std::ifstream file(path);
    auto info = json::parse(file).as_object();
    auto checksum = info.at("crc32c").as_int64();
    info.erase("crc32c");
    require(crc(json::serialize(info)) == checksum, "manifest CRC32C mismatch");
    // 进度与清单共用校验格式。恢复备份时即使文件改了名，也不能改变开放范围。
    if (path.extension() == ".json") {
        auto verified = info.at("verified").as_int64(), last = info.at("last").as_int64();
        require((info.at("status") == "complete" && verified == last) ||
                (info.at("status") == "partial" && verified < last), "invalid sealed manifest");
    } else if (path.extension() == ".progress") {
        auto& status = info.at("status");
        require(status == "writing" || status == "waiting" || status == "metadata_pending",
                "invalid progress status");
    }
    return info;
}

void check_status(const json::object& info, const Header& header, Number first) {
    auto verified = info.at("verified").as_int64();
    auto last = info.at("last").as_int64();
    require(info.at("first") == first && first <= last && last < std::numeric_limits<Number>::max()
            && verified >= 0 && verified <= last
            && verified == std::min(info.at("durable").as_int64(), info.at("processed").as_int64())
            && metadata(header) == metadata(parse_header(info)), "invalid manifest range or identity");
}

// 显式断档从 .resume 的独立起点恢复，原始记录号保持不变。
Header initial_header(const fs::path& dir) {
    return parse_header(load_status(dir / (fs::exists(dir / "1.resume") ? "1.resume" : "1.json")));
}

std::string gap_reason(const json::object& link) {
    // 老清单沿用录制器的错误名。历史页面展示触发原因，不透传可能含路径的系统异常。
    const auto& cause = link.at("reason").as_string();
    if (cause == "unconfirmed_market") return "market_queue_full";
    if (cause == "market_queue_full" || cause == "disk_queue_full" || cause == "result_queue_full" ||
        cause == "disk_full" || cause == "low_space" || cause == "sync_failed") return std::string(cause);
    return "storage_error";
}

void restore_start(const fs::path& dir, Header& header, Number& first, const json::object& link) {
    auto next = link.at("next").as_int64();
    require(metadata(parse_header(link)) == metadata(header) && link.at("first") == first &&
            next > first && fs::exists(file_for(dir, next, ".json")), "invalid resume boundary");
    auto path = file_for(dir, next, ".start");
    auto size = fs::file_size(path);
    require(size <= max_frame, "resume checkpoint too large");
    std::ifstream file(path, std::ios::binary);
    std::string bytes(size, '\0');
    require(file.read(bytes.data(), size) && link.at("anchor_crc32c") == crc(bytes),
            "resume checkpoint CRC32C mismatch");
    auto state = json::parse(bytes).as_object();
    const auto& view = state.at("view").as_object();
    require(view.at("record") == next - 1 && view.at("batch").as_string() == header.batch &&
            view.at("symbol").as_string() == header.instrument.symbol &&
            view.at("source").as_string() == header.source &&
            view.at("tick").as_string() == header.instrument.tick &&
            view.at("step").as_string() == header.instrument.step, "resume checkpoint identity mismatch");
    header.anchor = std::make_shared<const Book>(CheckpointTimer::restore(state));
    header.recovery.reset();
    header.gap_reason = gap_reason(link);
    header.gap_first = first;
    header.gap_last = next - 1;
    first = next;
}

} // namespace

Recorder::Recorder(fs::path dir, Instrument instrument, std::string batch, std::string source,
                   SegmentLimits limits)
    : dir(dir), header{instrument, std::move(batch), std::move(source)}, limits(limits) {
    if (!awaiting_precision() || !instrument.step.empty() || header.source == "synthetic") {
        units("0", instrument.tick);
        units("0", instrument.step);
    }
    require(limits.bytes > 0 && limits.duration_ms > 0 && limits.wait_ms >= 0, "invalid segment limits");
    require(fs::create_directories(dir), "recording directory exists");
}

Recorder::Recorder(fs::path dir, Header metadata_header, const Message& next,
                   const std::string& anchor, Number gap_first, Number since_ms, std::string reason)
    : dir(dir), header(std::move(metadata_header)) {
    require(next.record > gap_first && next.type == "delta", "invalid resume delta");
    fs::create_directories(dir);
    auto start_path = file_for(dir, next.record, ".start");
    auto link_path = file_for(dir, gap_first, ".resume");
    require(!fs::exists(start_path) && !fs::exists(link_path) &&
            !fs::exists(file_for(dir, next.record, ".bin")), "recording already exists");
    require(anchor.size() <= max_frame, "resume checkpoint too large");
    auto state = json::parse(anchor).as_object();
    auto book = CheckpointTimer::restore(state);
    require(state.at("view").at("record") == next.record - 1 &&
            process(book, header.instrument, next).at("disposition") == "applied",
            "resume delta does not bridge checkpoint");
    // 起点必须先持久化。第一批增量和处置都确认后才原子开放这段历史。
    atomic_write(start_path, anchor);
    last = written = durable = processed = next.record - 1;
    append(next);
    confirm(next.record);
    finish();
    auto link = metadata(header);
    link["first"] = gap_first;
    link["next"] = next.record;
    link["since_ms"] = since_ms;
    link["until_ms"] = next.receive_ms;
    link["reason"] = std::move(reason);
    link["anchor_crc32c"] = crc(anchor);
    link["crc32c"] = crc(json::serialize(link));
    atomic_write(link_path, json::serialize(link));
}

void Recorder::set_precision(const Instrument& instrument) {
    require(awaiting_precision() && instrument.symbol == header.instrument.symbol, "unexpected instrument");
    units("0", instrument.tick);
    units("0", instrument.step);
    header.instrument = instrument;
}

void Recorder::append(const Message& msg, bool acknowledge_write) {
    require(msg.record == last + 1, "non-contiguous append");
    require(!msg.type.empty() && msg.type.size() <= 255 && msg.raw.size() <= max_frame, "invalid message size");
    poll(msg.mono_ms);
    if (msg.record == durable + 1) first_unflushed_ms = msg.receive_ms;
    if (!first) {
        first = msg.record;
        started = synced = msg.mono_ms;
        data = create(file_for(dir, first, ".bin"));
        index = create(file_for(dir, first, ".idx"));
        auto info = metadata(header);
        if (awaiting_precision()) info["metadata_pending"] = true;
        data << "TR01" << frame(json::serialize(info));
    }
    auto payload = pack(msg.record) + pack(msg.receive_ms) + pack(msg.connection) + pack(msg.round)
        + pack(msg.mono_ms) + pack(uint8_t(msg.type.size())) + msg.type + msg.raw;
    auto offset = data.tellp();
    data << frame(payload);
    index << index_entry(msg, offset);
    // 首条时间戳用于判断查询是否已进入活动段，不构成持久化或封存确认。
    if (msg.record == first) {
        data.flush();
        index.flush();
    }
    last = msg.record;
    if (acknowledge_write && written + 1 == last) written = last;
    if (data.tellp() >= limits.bytes) rotate(msg.mono_ms);
}

// 两个来源各自有序。任一通道缺号后冻结，不能以最后收到的编号冒充连续进度。
void Recorder::confirm(Number record, std::string checkpoint) {
    if (record != processed + 1) return;
    processed = record;
    if (!checkpoint.empty() && checkpoint.size() <= max_frame)
        checkpoints.emplace(record, std::move(checkpoint));
}

void Recorder::flush(Number mono_ms) {
    data.flush();
    index.flush();
    sync_file(file_for(dir, first, ".bin"));
    sync_file(file_for(dir, first, ".idx"));
    durable = written;
    first_unflushed_ms = -1;
    synced = mono_ms;
}

void Recorder::rotate(Number mono_ms) {
    flush(mono_ms);
    data.close();
    index.close();
    waiting.push_back({first, last, mono_ms});
    if (verified() < last)
        save_status(dir, header, first, last, durable, processed, awaiting_precision() ? "metadata_pending" : "waiting");
    first = 0;
}

void Recorder::publish(Number mono_ms, bool done) {
    if (awaiting_precision()) return;
    while (!waiting.empty()) {
        auto segment = waiting.front();
        bool complete = verified() >= segment.last;
        if (!complete && !done && mono_ms - segment.time_ms < limits.wait_ms) break;
        Number unknown_from_ms = -1;
        scan(dir, header, segment.first, segment.last, [&](const Header&, const Message& msg) {
            if (msg.record > verified() && unknown_from_ms < 0) unknown_from_ms = msg.receive_ms;
        });
        json::array published;
        while (!checkpoints.empty() && checkpoints.begin()->first <= segment.last) {
            const auto& [record, bytes] = *checkpoints.begin();
            if (record >= segment.first && record <= verified()) {
                atomic_write(file_for(dir, record, ".cp"), bytes);
                published.emplace_back(json::array{record, crc(bytes)});
            }
            checkpoints.erase(checkpoints.begin());
        }
        save_status(dir, header, segment.first, segment.last, durable, processed,
                    complete ? "complete" : "partial", std::move(published), unknown_from_ms);
        sealed = std::min(verified(), segment.last);
        waiting.pop_front();
    }
}

void Recorder::poll(Number mono_ms) {
    if (first && mono_ms - started >= limits.duration_ms) rotate(mono_ms);
    if (first && mono_ms - synced >= 1000) {
        flush(mono_ms);
        save_status(dir, header, first, last, durable, processed, awaiting_precision() ? "metadata_pending" : "writing");
    }
    publish(mono_ms, false);
}

void Recorder::finish() {
    require(last > 0, "empty recording");
    if (first) rotate(synced);
    // 调用者已排空两个通道，不会再收到新的确认。
    publish(synced, true);
}

void Recorder::seal_prefix(Number& since_ms) {
    // 写盘可能停在半帧。关闭旧流，保留原文件，只复核已持久化且已处理的前缀。
    data = std::ofstream{};
    index = std::ofstream{};
    if (first && (waiting.empty() || waiting.back().first != first)) {
        auto end = first_unflushed_ms < 0 ? last : std::max(last, durable + 1);
        waiting.push_back({first, end, synced});
        first = 0;
    }
    if (verified() == durable && first_unflushed_ms >= 0) since_ms = first_unflushed_ms;
    while (!waiting.empty() && waiting.front().first <= verified()) {
        auto segment = waiting.front();
        auto end = std::min(segment.last, verified());
        bool complete = end == segment.last;
        scan(dir, header, segment.first, end, {}, complete);
        if (!complete && end < durable) {
            // 处理确认比持久化更早中断，首条未确认的接收时间已写入索引。
            auto index_bytes = read_index(dir, segment.first, end + 1);
            auto entry = std::string_view(index_bytes).substr(index_bytes.size() - entry_bytes);
            since_ms = take<Number>(entry);
        }
        save_status(dir, header, segment.first, segment.last, durable, processed,
                    complete ? "complete" : "partial", {}, complete ? -1 : since_ms);
        sealed = end;
        waiting.pop_front();
    }
}

namespace {
std::shared_ptr<RecoveryCheckpoint> load_checkpoint(const fs::path& dir, const Header& header,
                                                    Number record, Number checksum) {
    try {
        auto path = file_for(dir, record, ".cp");
        if (!fs::is_regular_file(path) || fs::file_size(path) > max_frame) return {};
        std::ifstream in(path, std::ios::binary);
        std::string bytes(fs::file_size(path), '\0');
        if (!in.read(bytes.data(), bytes.size()) || crc(bytes) != checksum) return {};
        auto state = json::parse(bytes).as_object();
        auto& saved = state.at("view").as_object();
        if (saved.at("record") != record || saved.at("receive_ms").as_int64() < 0 ||
            saved.at("batch").as_string() != header.batch ||
            saved.at("source").as_string() != header.source ||
            saved.at("symbol").as_string() != header.instrument.symbol ||
            saved.at("tick").as_string() != header.instrument.tick ||
            saved.at("step").as_string() != header.instrument.step) return {};
        auto book = CheckpointTimer::restore(state);
        if (header.gap_reason == "confirmation_timeout" && !book.window.samples.empty()) {
            if (!header.recovery) {
                // 起点之前的价差不可核验，只从检查点的当前报价开始预热。
                auto [event_ms, spread] = book.window.samples.back();
                book.reset_window();
                book.window.observe(event_ms, spread);
                add_features(saved, &book);
            } else if (book.window.samples.front().first < header.recovery->book.feature_event_ms) {
                // 后续检查点按接收时间生成，其事件时间窗口仍可能跨缺口。
                return {};
            }
        }
        return std::make_shared<RecoveryCheckpoint>(std::move(book), std::move(saved));
    } catch (const std::exception&) {
        // 检查点损坏或不兼容时回退至另一个检查点或完整同步，原始记录错误仍需报告。
        return {};
    }
}

void describe(json::array* segments, const json::object& info, bool sealed) {
    auto first = info.at("first").as_int64(), limit = info.at("verified").as_int64();
    json::object segment{{"first", first}, {"last", info.at("last")},
        {"status", info.at("status")}, {"available_to", nullptr}};
    if (sealed && limit >= first) segment["available_to"] = limit;
    segments->emplace_back(std::move(segment));
}

// 连续超时的段合并为一个缺口。后续段须有自身的连续确认，盘口从空状态等待同步或独立检查点。
bool after_timeout(const fs::path& dir, Header& header, Number verified, Number& last,
                   json::array* segments = nullptr) {
    for (;;) {
        auto path = file_for(dir, last + 1, ".json");
        if (!fs::exists(path)) return false;
        auto next = load_status(path);
        check_status(next, header, last + 1);
        if (next.at("verified").as_int64() > last) break;
        if (segments) describe(segments, next, false);
        last = next.at("last").as_int64();
    }
    header.gap_first = verified + 1;
    header.gap_last = last;
    header.gap_reason = "confirmation_timeout";
    header.anchor = std::make_shared<Book>();
    header.recovery.reset();
    return true;
}

void find_recovery(const fs::path& dir, Header& header, const json::object& info) {
    if (header.gap_reason != "confirmation_timeout" || header.recovery) return;
    for (const auto& entry : info.at("checkpoints").as_array()) {
        auto record = entry.at(0).as_int64();
        require(record >= info.at("first").as_int64() && record <= info.at("verified").as_int64(),
                "checkpoint outside verified range");
        header.recovery = load_checkpoint(dir, header, record, entry.at(1).as_int64());
        if (header.recovery) break;
    }
}
} // namespace

void read_recording(const fs::path& dir, const Visitor& visit, Number begin) {
    auto header = initial_header(dir);
    for (Number first = 1; ; ) {
        auto link = file_for(dir, first, ".resume");
        if (fs::exists(link)) restore_start(dir, header, first, load_status(link));
        auto path = file_for(dir, first, ".json");
        if (!fs::exists(path)) break;
        auto info = load_status(path);
        auto verified = info.at("verified").as_int64();
        auto last = info.at("last").as_int64();
        check_status(info, header, first);
        find_recovery(dir, header, info);
        if (verified >= std::max(first, begin))
            scan(dir, header, first, verified, visit, verified == last, nullptr, begin);
        first = verified + 1;
        if (verified < last && !fs::exists(file_for(dir, first, ".resume"))) {
            if (!after_timeout(dir, header, verified, last)) break;
            first = last + 1;
        }
    }
}

json::object seek_recording(const fs::path& dir, Number target_ms, Book* restored) {
    if (restored) *restored = Book{};
    Header header;
    if (fs::exists(dir / "1.json") || fs::exists(dir / "1.resume")) header = initial_header(dir);
    else if (fs::exists(dir / "1.progress")) header = parse_header(load_status(dir / "1.progress"));
    else {
        require(fs::exists(dir / "1.bin"), "missing sealed manifest");
        header.instrument.symbol.clear();
    }
    struct Range { Number first, last; };
    std::vector<Range> ranges;
    std::vector<std::pair<Number, Number>> candidates;
    Number next_valid = 0;
    bool reached = false;
    json::object view{{"symbol", header.instrument.symbol}, {"batch", header.batch},
                      {"source", header.source}, {"valid", false}, {"checkpoint", 0},
                      {"record", 0}, {"bids", json::array{}}, {"asks", json::array{}}};
    for (Number first = 1; ; ) {
        auto path = file_for(dir, first, ".resume");
        if (fs::exists(path)) {
            auto link = load_status(path);
            auto next = link.at("next").as_int64();
            if (target_ms < link.at("since_ms").as_int64() || reached) break;
            if (target_ms < link.at("until_ms").as_int64()) {
                view["reason"] = "recording_gap";
                view["recording_gap_reason"] = gap_reason(link);
                view["unknown"] = json::array{first, next - 1};
                view["last_verified"] = first - 1;
                view["next_valid_record"] = next;
                return view;
            }
            restore_start(dir, header, first, link);
            candidates.clear();
            ranges.clear();
        }
        if (!fs::exists(file_for(dir, first, ".json"))) {
            if (reached || (!fs::exists(file_for(dir, first, ".bin")) &&
                            !fs::exists(file_for(dir, first, ".progress")))) break;
            // 活动段没有索引校验和。仅在首帧 CRC 和索引都通过时，才允许沿用前段报价。
            try {
                Number since = 0;
                scan(dir, header, first, first, [&](const Header&, const Message& msg) {
                    since = msg.receive_ms;
                }, false);
                if (target_ms < since) break;
            } catch (const std::exception&) {
                // 首帧可能仍在写入，无法判断边界时保持未知。
            }
            view["reason"] = "unknown_tail";
            view["unknown"] = json::array{first, nullptr};
            view["last_verified"] = first - 1;
            return view;
        }
        auto info = load_status(file_for(dir, first, ".json"));
        check_status(info, header, first);
        auto verified = info.at("verified").as_int64(), last = info.at("last").as_int64();
        if (!reached) {
            find_recovery(dir, header, info);
            auto contents = read_index(dir, first, verified);
            if (auto checksum = info.if_contains("index_crc32c"))
                require(*checksum == crc(contents), "index CRC32C mismatch");
            std::string_view entries(contents);
            auto end = first - 1;
            while (!entries.empty()) {
                auto receive = take<Number>(entries);
                auto record = take<Number>(entries);
                take<Number>(entries);
                require(record == end + 1, "bad index record");
                if (receive > target_ms) {
                    reached = true;
                    break;
                }
                end = record;
            }
            if (end >= first) ranges.push_back({first, end});
        }
        if (auto list = info.if_contains("checkpoints")) {
            for (const auto& entry : list->as_array()) {
                const auto& pair = entry.as_array();
                auto record = pair.at(0).as_int64();
                require(record >= first && record <= verified, "checkpoint outside verified range");
                if (!ranges.empty() && record <= ranges.back().last)
                    candidates.emplace_back(record, pair.at(1).as_int64());
                else if (!next_valid && (header.restores(record) ||
                         load_checkpoint(dir, header, record, pair.at(1).as_int64())))
                    next_valid = record;
            }
        }
        if (verified < last) {
            if (fs::exists(file_for(dir, verified + 1, ".resume"))) {
                first = verified + 1;
                continue;
            }
            auto cutoff = info.if_contains("unknown_from_ms");
            if (!reached && (!cutoff || target_ms >= cutoff->as_int64())) {
                if (after_timeout(dir, header, verified, last)) {
                    ranges.clear();
                    candidates.clear();
                    next_valid = 0;
                    first = last + 1;
                    continue;
                }
                view["reason"] = "unknown_tail";
                view["unknown"] = json::array{verified + 1, last};
                view["last_verified"] = verified;
                return view;
            }
            break;
        }
        if (reached && next_valid) break;
        first = last + 1;
    }
    if (ranges.empty()) {
        if (header.gap_reason == "confirmation_timeout") {
            view["reason"] = "recording_gap";
            view["recording_gap_reason"] = header.gap_reason;
            view["unknown"] = json::array{header.gap_first, header.gap_last};
            view["last_verified"] = header.gap_first - 1;
            view["next_valid_record"] = next_valid;
            return view;
        }
        view["reason"] = "before_start";
        return view;
    }
    Book book;
    Number checkpoint = 0;
    for (auto candidate = candidates.rbegin(); candidate != candidates.rend(); ++candidate) {
        auto [record, checksum] = *candidate;
        if (header.restores(record)) {
            // 独立起点已经校验过，由 recorded_view 补齐可能与之重合的断档标记。
            checkpoint = record;
            break;
        }
        auto state = load_checkpoint(dir, header, record, checksum);
        if (!state || state->view.at("receive_ms").as_int64() > target_ms) continue;
        book = std::move(state->book);
        view = std::move(state->view);
        checkpoint = record;
        break;
    }
    for (auto [first, last] : ranges) {
        if (last < checkpoint) continue;
        scan(dir, header, first, last, [&](const Header& meta, const Message& msg) {
            require(msg.receive_ms <= target_ms, "future record in time index");
            if (msg.record == checkpoint && !meta.restores(msg.record)) {
                require(view.at("receive_ms") == msg.receive_ms, "checkpoint time mismatch");
                view["batch"] = meta.batch;
                view["source"] = meta.source;
                view["raw"] = msg.raw;
                view["mono_ms"] = msg.mono_ms;
            } else {
                view = recorded_view(book, meta, msg);
            }
        }, false, nullptr, checkpoint);
    }
    if (!checkpoint && header.anchor && header.anchor->valid) checkpoint = header.gap_last;
    view["checkpoint"] = checkpoint;
    if (book.valid) {
        view["known_bids"] = known_levels(book.bids);
        view["known_asks"] = known_levels(book.asks);
        view["bid_floor"] = book.bid_floor;
        view["ask_ceiling"] = book.ask_ceiling;
    } else {
        if (!book.version) view["reason"] = "missing_context";
        if (!book.gaps.empty() && !book.gaps.back().recovered_record)
            view["gap_interval"] = json::array{book.gaps.back().first, book.gaps.back().last};
        view["next_valid_record"] = next_valid;
    }
    if (restored) *restored = std::move(book);
    return view;
}

void rebuild_index(const fs::path& dir) {
    auto header = initial_header(dir);
    for (Number first = 1; ; ) {
        auto link = file_for(dir, first, ".resume");
        if (fs::exists(link)) restore_start(dir, header, first, load_status(link));
        if (!fs::exists(file_for(dir, first, ".json"))) break;
        auto info = load_status(file_for(dir, first, ".json"));
        check_status(info, header, first);
        auto last = info.at("last").as_int64();
        auto verified = info.at("verified").as_int64();
        auto next = fs::exists(file_for(dir, verified + 1, ".resume")) ? verified + 1 : last + 1;
        std::string rebuilt;
        // 异常后的 partial 文件可能保留半帧。索引只需覆盖已开放的连续记录。
        if (verified < first) {
            first = next;
            continue;
        }
        scan(dir, header, first, verified, {}, verified == last, &rebuilt);
        auto path = file_for(dir, first, ".idx");
        if (fs::exists(path)) {
            require(!fs::is_symlink(path) && fs::is_regular_file(path), "unsafe index path");
            std::ifstream input(path, std::ios::binary);
            std::string previous(rebuilt.size(), '\0');
            if (input.read(previous.data(), previous.size()) && previous == rebuilt && (verified < last || input.peek() == EOF)) {
                first = next;
                continue;
            }
            // 只替换派生索引，保留原文件以便诊断。
            auto backup = path.string() + ".bad";
            while (fs::exists(backup)) backup += ".bad";
            fs::create_hard_link(path, backup);
        }
        atomic_write(path, rebuilt);
        first = next;
    }
}

namespace {
// 字节统计按接收编号闭区间切分，分段头和清单归入该段第一条记录。
struct Measurement {
    Number first, last;
    Number records = 0, deltas = 0, rotations = 0, disconnects = 0;
    Number from_ms = 0, to_ms = 0, first_depth = 0, last_depth = 0, max_depth_interval = 0;
    Number raw = 0, snapshots = 0, binary = 0, manifests = 0, checkpoints = 0;
    std::string error;

    void observe(const Message& msg) {
        if (msg.record < first || msg.record > last) return;
        if (!records) from_ms = msg.receive_ms;
        if (msg.receive_ms < to_ms) error = "receive clock moved backwards";
        ++records;
        to_ms = msg.receive_ms;
        if (msg.type == "delta") {
            if (!deltas) first_depth = msg.receive_ms;
            else if (error.empty()) max_depth_interval = std::max(max_depth_interval, msg.receive_ms - last_depth);
            ++deltas;
            last_depth = msg.receive_ms;
        }
        if (msg.type == "disconnect") {
            if (msg.raw == "planned_rotation") ++rotations;
            else ++disconnects;
        }
        (msg.type == "snapshot" ? snapshots : raw) += msg.raw.size();
    }

    void segment(const fs::path& dir, const json::object& info, Number start, Number end) {
        if (start > last || end < first || !error.empty()) return;
        try {
            require(info.at("status") == "complete" && info.at("verified") == end,
                    "measurement requires sealed segments");
            auto index = read_index(dir, start, end);
            require(info.at("index_crc32c") == crc(index), "index CRC32C mismatch");
            auto offset = [&](Number record) {
                std::string_view entry(index);
                entry.remove_prefix((record - start) * entry_bytes + 2 * sizeof(Number));
                return take<Number>(entry);
            };
            auto size = Number(fs::file_size(file_for(dir, start, ".bin")));
            auto start_offset = first > start ? offset(first) : 0;
            auto stop = last < end ? offset(last + 1) : size;
            require(0 <= start_offset && start_offset < stop && stop <= size, "invalid segment offsets");
            binary += stop - start_offset;
            if (start >= first) {
                manifests += fs::file_size(file_for(dir, start, ".json"));
                auto progress = file_for(dir, start, ".progress");
                if (fs::exists(progress)) manifests += fs::file_size(progress);
            }
            for (const auto& entry : info.at("checkpoints").as_array()) {
                const auto& pair = entry.as_array();
                auto record = pair.at(0).as_int64();
                require(record >= start && record <= end, "checkpoint outside segment");
                if (record < first || record > last) continue;
                auto path = file_for(dir, record, ".cp");
                auto size = fs::file_size(path);
                require(size <= max_frame, "checkpoint too large");
                std::string bytes(size, '\0');
                std::ifstream file(path, std::ios::binary);
                require(file.read(bytes.data(), size) && pair.at(1) == crc(bytes), "checkpoint CRC32C mismatch");
                checkpoints += size;
            }
        } catch (const std::exception& failure) {
            // 侧文件损坏时禁止估算，不改变原始记录核查结论。
            error = failure.what();
        }
    }

    void append(json::object& report, const Header& header) const {
        if (!error.empty() || records != last - first + 1 || report.at("status") == "damaged") {
            report["measurement_error"] = error.empty() ? "range incomplete or damaged" : error;
            return;
        }
        json::object sizes{{"raw", raw}, {"snapshots", snapshots}, {"record_headers", binary - raw - snapshots},
                           {"checkpoints", checkpoints}, {"index", records * entry_bytes}, {"manifests", manifests}};
        report["measurement"] = json::object{{"batch", header.batch}, {"symbol", header.instrument.symbol},
            {"source", header.source}, {"first", first}, {"last", last}, {"from_ms", from_ms}, {"to_ms", to_ms},
            {"first_depth_ms", first_depth}, {"last_depth_ms", last_depth}, {"max_depth_interval_ms", max_depth_interval},
            {"records", records}, {"deltas", deltas}, {"planned_rotations", rotations},
            {"unplanned_disconnects", disconnects}, {"bytes", std::move(sizes)}};
    }
};
} // namespace

json::object inspect_recording(const fs::path& dir, bool tail_only, Number begin, Number end,
                               json::array* segments) {
    Measurement usage{begin, end};
    Book book;
    Header header;
    Number verified = 0, last = 0, last_valid = 0, available = 0;
    bool replayable = false;
    json::object report{{"status", "complete"}, {"recording_gaps", json::array{}},
                        {"recording_gap_reasons", json::array{}}};
    auto observe = [&](const Header& meta, const Message& msg) {
        if (!tail_only) {
            if (meta.anchor) recorded_view(book, meta, msg);
            else process(book, meta.instrument, msg);
        }
        if (begin) usage.observe(msg);
        verified = msg.record;
        if (book.valid) last_valid = msg.record;
    };
    bool open_end = false;
    try {
        for (Number first = 1; ; ) {
            auto link = file_for(dir, first, ".resume");
            if (fs::exists(link)) {
                auto info = load_status(link);
                if (first == 1) header = parse_header(info);
                restore_start(dir, header, first, info);
            }
            if (header.anchor && first == header.gap_last + 1) {
                report.at("recording_gap_reasons").as_array().emplace_back(header.gap_reason);
                report.at("recording_gaps").as_array().emplace_back(json::array{header.gap_first, header.gap_last});
            }
            auto path = file_for(dir, first, ".json");
            bool sealed = fs::exists(path);
            if (!sealed) {
                path = file_for(dir, first, ".progress");
                if (!fs::exists(path)) {
                    if (!fs::exists(file_for(dir, first, ".bin"))) {
                        require(first > 1, "missing durable processing evidence");
                        break;
                    }
                    // 首次持久化前可能尚无进度文件，不能据此断言损坏或已开放。
                    open_end = true;
                    report["status"] = "unsealed";
                    if (segments) segments->emplace_back(json::object{{"first", first}, {"last", nullptr},
                        {"status", "writing"}, {"available_to", nullptr}});
                    break;
                }
                open_end = true;
            }
            auto info = load_status(path);
            if (first == 1) header = parse_header(info);
            check_status(info, header, first);
            last = info.at("last").as_int64();
            auto limit = info.at("verified").as_int64();
            // 录制中的进度只供诊断，封存之后才能将连续确认位置标为可回放。
            if (segments) describe(segments, info, sealed);
            if (!sealed && info.at("status") == "metadata_pending") {
                report["reason"] = "metadata_pending";
                report["durable"] = info.at("durable");
            }
            // 启动只核查清单链和尾段原始帧，避免开机重放整天行情。
            if (tail_only && sealed && limit == last && fs::exists(file_for(dir, last + 1, ".bin"))) {
                verified = last;
                first = last + 1;
                continue;
            }
            if (tail_only) report["checked_from"] = first;
            if (begin) usage.segment(dir, info, first, last);
            if (sealed && !tail_only) find_recovery(dir, header, info);
            if (limit >= first)
                scan(dir, header, first, limit, observe, sealed && limit == last);
            // 未封存时的 verified、last_valid 仅供崩溃诊断，不能据此开放回放。
            if (sealed) {
                available = verified;
                replayable = last_valid > 0;
            }
            if (!sealed || limit < last) {
                if (sealed && fs::exists(file_for(dir, limit + 1, ".resume"))) {
                    first = limit + 1;
                    continue;
                }
                if (sealed && after_timeout(dir, header, limit, last, segments)) {
                    first = last + 1;
                    continue;
                }
                report["status"] = sealed ? "partial" : "unsealed";
                // 等待某一段确认时，后续分段照常写入。只给目录展示其状态，不跨过缺口。
                for (auto next = last + 1; segments; ) {
                    auto pending = file_for(dir, next, ".json");
                    if (!fs::exists(pending)) pending = file_for(dir, next, ".progress");
                    if (!fs::exists(pending)) break;
                    auto later = load_status(pending);
                    check_status(later, header, next);
                    describe(segments, later, false);
                    next = later.at("last").as_int64() + 1;
                }
                break;
            }
            first = last + 1;
        }
    } catch (const std::exception& error) {
        report["status"] = "damaged";
        report["first_bad"] = verified + 1;
        report["error"] = error.what();
    }
    report["verified"] = verified;
    if (!tail_only) {
        report["last_valid"] = last_valid;
        report["available_to"] = available ? json::value(available) : nullptr;
        report["replayable"] = replayable && !report.contains("error");
    }
    if (verified < last || open_end || report.contains("error")) {
        json::array unknown{verified + 1, nullptr};
        if (!open_end && last > verified) unknown[1] = last;
        report["unknown"] = std::move(unknown);
    }
    if (begin) usage.append(report, header);
    return report;
}

json::object recorded_view(Book& book, const Header& header, const Message& msg) {
    bool resumed = header.anchor && msg.record == header.gap_last + 1;
    if (resumed) book = *header.anchor;
    json::object view;
    if (header.restores(msg.record)) {
        // 检查点已经包含本条的处置，不能把增量再交给价位簿一次。
        book = header.recovery->book;
        view = header.recovery->view;
        require(view.at("receive_ms") == msg.receive_ms, "checkpoint time mismatch");
    } else view = process(book, header.instrument, msg);
    if (resumed) {
        view["recording_gap_reason"] = header.gap_reason;
        view["recording_gap_first"] = header.gap_first;
        view["recording_gap_last"] = header.gap_last;
    }
    view["raw"] = msg.raw;
    view["batch"] = header.batch;
    view["source"] = header.source;
    view["mono_ms"] = msg.mono_ms;
    return view;
}

} // namespace tick
