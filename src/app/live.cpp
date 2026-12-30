#include "app/live.hpp"
#include "feed/transport.hpp"
#include "recording/queue.hpp"
#include "recording/recording.hpp"
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/signal_set.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <iostream>
#include <optional>

namespace tick {
namespace json = boost::json;
using namespace std::chrono;

static Instrument precision(const std::string& symbol, const std::string& raw) {
    Instrument result{symbol, "", ""};
    auto response = json::parse(raw);
    const auto& symbols = response.at("symbols").as_array();
    if (symbols.size() != 1 || symbols[0].at("symbol").as_string() != symbol)
        throw std::runtime_error("exchangeInfo symbol mismatch");
    for (const auto& filter : symbols[0].at("filters").as_array()) {
        auto& type = filter.at("filterType").as_string();
        if (type == "PRICE_FILTER") result.tick = filter.at("tickSize").as_string();
        if (type == "LOT_SIZE") result.step = filter.at("stepSize").as_string();
    }
    units("0", result.tick);
    units("0", result.step);
    return result;
}

struct Live {
    Transport& transport;
    std::filesystem::path root;
    Header header;
    steady_clock::time_point started = steady_clock::now();
    std::optional<Recorder> recorder;
    MessageQueue startup{};
    Book book;
    Number sequence = 0, connection = 1, round = 1;
    bool requesting = false;
    std::string failure;

    Number elapsed() const { return duration_cast<milliseconds>(steady_clock::now() - started).count(); }

    void run(net::awaitable<void> task) {
        net::co_spawn(transport.io, std::move(task), [this](std::exception_ptr error) {
            if (!error) return;
            try {
                std::rethrow_exception(error);
            } catch (const std::exception& exception) {
                failure = exception.what();
                transport.io.stop();
            }
        });
    }

    void deliver(const Message& message) {
        recorder->append(message);
        auto view = recorded_view(book, header, message);
        recorder->confirm(message.record);
        round = book.sync_round;
        view.erase("raw");
        view["recording"] = "recording";
        std::cout << json::serialize(view) << std::endl;
    }

    void receive(std::string type, std::string raw, Number response_round = 0) {
        auto now = duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
        Message message{++sequence, now, connection, response_round ? response_round : round,
                        std::move(type), std::move(raw), elapsed()};
        bool delta = message.type == "delta";
        if (recorder) deliver(message);
        else if (!startup.push(std::make_shared<const Message>(std::move(message))))
            throw std::runtime_error("metadata queue full");
        if (!requesting && delta && (!recorder || book.reason == "waiting_snapshot")) {
            requesting = true;
            run(synchronize());
        }
    }

    net::awaitable<void> synchronize() {
        auto& symbol = header.instrument.symbol;
        if (!recorder) {
            auto metadata = co_await transport.get("/api/v3/exchangeInfo?symbol=" + symbol);
            header.instrument = precision(symbol, metadata);
            recorder.emplace(root / header.batch / symbol, header.instrument, header.batch, header.source);
            while (auto message = startup.pop()) deliver(*message);
            receive("control", std::move(metadata));
        }
        for (;;) {
            auto requested = round;
            auto snapshot = co_await transport.get("/api/v3/depth?symbol=" + symbol + "&limit=1000");
            receive("snapshot", std::move(snapshot), requested);
            if (book.reason != "old_snapshot" && book.reason != "waiting_snapshot") break;
            net::steady_timer pause(transport.io, 1s);
            co_await pause.async_wait(net::use_awaitable);
        }
        requesting = false;
    }

    net::awaitable<void> poll() {
        net::steady_timer timer(transport.io);
        for (;;) {
            timer.expires_after(100ms);
            co_await timer.async_wait(net::use_awaitable);
            if (recorder) recorder->poll(elapsed());
        }
    }
};

int live_command(int argc, char** argv) {
    Number duration_ms = 0;
    if (argc >= 6 && std::string_view(argv[argc - 2]) == "--duration-ms") {
        duration_ms = units(argv[argc - 1], "1");
        if (duration_ms <= 0 || duration_ms > 604800000) throw std::invalid_argument("invalid duration");
        argc -= 2;
    }
    bool mock = argc == 6 && std::string_view(argv[3]) == "--mock";
    if (!mock && !(argc == 4 && std::string_view(argv[3]) == "--authorized-binance"))
        throw std::invalid_argument("live ROOT (--mock PORT CA | --authorized-binance) [--duration-ms N]. "
                                    "Confirm user and server regions, data use and retention before real access.");
    net::io_context io;
    net::ssl::context tls(net::ssl::context::tls_client);
    tls.set_verify_mode(net::ssl::verify_peer);
    if (mock) {
        auto port = units(argv[4], "1");
        if (!port || port > 65535) throw std::invalid_argument("invalid mock port");
        tls.load_verify_file(argv[5]);
    } else tls.set_default_verify_paths();
    Transport transport{io, tls, mock ? argv[4] : ""};
    auto batch = std::to_string(system_clock::now().time_since_epoch().count());
    Live live{transport, argv[2], {Instrument{}, batch, mock ? "mock" : "binance_spot"}};
    net::signal_set signals(io, SIGTERM, SIGINT);
    signals.async_wait([&](auto, int) { io.stop(); });
    net::steady_timer duration(io, milliseconds(duration_ms));
    if (duration_ms) duration.async_wait([&](auto) { io.stop(); });
    live.run(transport.stream(live.header.instrument.symbol, [&](auto type, auto payload) {
        live.receive(std::move(type), std::move(payload));
    }));
    live.run(live.poll());
    io.run();
    if (live.recorder) {
        live.receive("disconnect", live.failure.empty() ? "stopped" : live.failure);
        live.recorder->finish();
    }
    if (!live.failure.empty()) throw std::runtime_error(live.failure);
    return 0;
}

} // namespace tick
