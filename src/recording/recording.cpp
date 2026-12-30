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
    auto tmp = path.string() + ".tmp";
    auto out = create(tmp);
    out << bytes;
    out.close();
    sync_file(tmp);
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

void scan(const fs::path& dir, const Header& header, Number last, const Visitor& visit) {
    auto path = dir / "1.bin";
    auto end = fs::file_size(path);
    std::ifstream in(path, std::ios::binary), index(dir / "1.idx", std::ios::binary);
    char magic[4];
    require(in.read(magic, 4) && std::string_view(magic, 4) == "TR01", "unsupported recording version");
    require(json::parse(read_frame(in, end)) == metadata(header), "segment header mismatch");
    for (Number n = 1; n <= last; ++n) {
        auto offset = in.tellg();
        Message msg;
        try {
            msg = decode_record(read_frame(in, end));
            require(msg.record == n, "non-contiguous record");
            auto expected = index_entry(msg, offset);
            std::string actual(expected.size(), '\0');
            require(index.read(actual.data(), actual.size()) && actual == expected, "bad index");
        } catch (const std::exception& error) {
            throw std::runtime_error("record=" + std::to_string(n) + " offset=" +
                                     std::to_string(offset) + " " + error.what());
        }
        if (visit) visit(header, msg);
    }
    require(in.peek() == EOF && index.peek() == EOF, "unexpected segment tail");
}

} // namespace

Recorder::Recorder(fs::path dir, Instrument instrument, std::string batch, std::string source)
    : dir(dir), header{instrument, std::move(batch), std::move(source)} {
    units("0", instrument.tick);
    units("0", instrument.step);
    require(fs::create_directories(dir), "recording directory exists");
    data = create(dir / "1.bin");
    index = create(dir / "1.idx");
    data << "TR01" << frame(json::serialize(metadata(header)));
}

void Recorder::append(const Message& msg) {
    require(msg.record == last + 1, "non-contiguous append");
    require(!msg.type.empty() && msg.type.size() <= 255 && msg.raw.size() <= max_frame, "invalid message size");
    auto payload = pack(msg.record) + pack(msg.receive_ms) + pack(msg.connection) + pack(msg.round)
        + pack(msg.mono_ms) + pack(uint8_t(msg.type.size())) + msg.type + msg.raw;
    auto offset = data.tellp();
    data << frame(payload);
    index << index_entry(msg, offset);
    last = msg.record;
}

void Recorder::confirm(Number record) {
    require(record == processed + 1, "missing disposition");
    processed = record;
}

void Recorder::finish() {
    data.close();
    index.close();
    sync_file(dir / "1.bin");
    sync_file(dir / "1.idx");
    require(last > 0 && processed == last, "unconfirmed recording");
    scan(dir, header, last, {});
    auto manifest = metadata(header);
    manifest["last"] = manifest["verified"] = last;
    atomic_write(dir / "1.json", json::serialize(manifest));
}

void read_recording(const fs::path& dir, const Visitor& visit) {
    auto path = dir / "1.json";
    require(fs::is_regular_file(path) && fs::file_size(path) <= max_frame, "missing sealed manifest");
    std::ifstream file(path);
    auto manifest = json::parse(file).as_object();
    auto last = manifest.at("verified").as_int64();
    require(last > 0 && manifest.at("last") == last, "invalid manifest range");
    scan(dir, parse_header(manifest), last, visit);
}

json::object recorded_view(Book& book, const Header& header, const Message& msg) {
    auto view = process(book, header.instrument, msg);
    view["raw"] = msg.raw;
    view["batch"] = header.batch;
    view["source"] = header.source;
    view["mono_ms"] = msg.mono_ms;
    return view;
}

} // namespace tick
