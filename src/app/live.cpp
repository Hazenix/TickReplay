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
#include <random>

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

struct Timing {
    Number invalid = -1, attempted = 0, subscribed = 0, snapshot = 0;

    json::object recovered(Number now) const {
        return {{"invalid_ms", invalid}, {"wait_ms", attempted - invalid},
                {"subscribe_ms", subscribed - attempted}, {"snapshot_ms", snapshot - subscribed},
                {"catch_up_ms", now - snapshot}, {"total_ms", now - invalid}};
    }
};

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
    Timing recovery;
    std::mt19937 random{std::random_device{}()};
    unsigned attempts = 0;
    Number last_depth = -1;

    milliseconds backoff() {
        auto cap = transport.fast ? 3000 : 60000;
        auto wait = std::min(cap, (transport.fast ? 50 : 1000) << std::min(attempts++, 6u));
        auto jitter = std::uniform_int_distribution<>(0, wait / 5)(random);
        return milliseconds(wait == cap ? wait - jitter : wait + jitter);
    }

    net::awaitable<void> sleep(milliseconds duration) {
        net::steady_timer delay(transport.io, duration);
        co_await delay.async_wait(net::use_awaitable);
    }

    net::awaitable<void> connect() {
        for (;;) {
            while (transport.blocked_until > steady_clock::now())
                co_await sleep(ceil<milliseconds>(transport.blocked_until - steady_clock::now()));
            recovery.attempted = elapsed();
            try {
                co_await transport.stream(header.instrument.symbol, [this](auto type, auto payload) {
                    if (type == "connect") recovery.subscribed = elapsed();
                    if (type == "delta") {
                        last_depth = elapsed();
                        if (payload.find("serverShutdown") != std::string::npos) {
                            boost::system::error_code error;
                            auto event = json::parse(payload, error);
                            if (!error && event.is_object() && event.as_object().if_contains("e")
                                && event.at("e") == "serverShutdown") {
                                receive("control", std::move(payload));
                                throw std::runtime_error("serverShutdown");
                            }
                        }
                    }
                    receive(std::move(type), std::move(payload));
                });
            } catch (const std::exception& exception) {
                failure = exception.what();
            }
            if (transport.denied) throw std::runtime_error(failure);
            receive("disconnect", failure);
            last_depth = -1;
            ++connection;
            round = 1;
            requesting = false;
            auto delay = backoff();
            std::cerr << header.instrument.symbol << " " << failure << " retry_ms=" << delay.count() << std::endl;
            co_await sleep(delay);
        }
    }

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
        if (connection == message.connection) round = book.sync_round;
        if (book.valid && message.connection == connection) {
            attempts = 0;
            failure.clear();
            if (recovery.invalid >= 0) {
                view["recovery"] = recovery.recovered(message.mono_ms);
                recovery.invalid = -1;
            }
        }
        view.erase("raw");
        view["recording"] = "recording";
        std::cout << json::serialize(view) << std::endl;
    }

    void receive(std::string type, std::string raw, Number response_round = 0, Number origin = 0) {
        auto now = duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
        Message message{++sequence, now, origin ? origin : connection, response_round ? response_round : round,
                        std::move(type), std::move(raw), elapsed()};
        if (message.type == "disconnect" && recovery.invalid < 0) recovery.invalid = message.mono_ms;
        bool delta = message.type == "delta";
        if (recorder) deliver(message);
        else if (!startup.push(std::make_shared<const Message>(std::move(message))))
            throw std::runtime_error("metadata queue full");
        if (!requesting && delta && (!recorder || book.reason == "waiting_snapshot")) {
            requesting = true;
            run(synchronize(connection));
        }
    }

    net::awaitable<std::string> request(Number origin, std::string path, bool snapshot) {
        while (origin == connection) {
            auto now = steady_clock::now();
            auto allowed = transport.blocked_until;
            if (snapshot) allowed = std::max(allowed, transport.next_snapshot);
            if (allowed > now) {
                co_await sleep(ceil<milliseconds>(allowed - now));
                continue;
            }
            if (snapshot) transport.next_snapshot = now + (transport.fast ? 50ms : 1s);
            try {
                co_return co_await transport.get(path);
            } catch (const std::exception& exception) {
                if (transport.denied) throw;
                if (origin != connection) break;
                failure = exception.what();
                std::cerr << header.instrument.symbol << " " << path << " " << failure << std::endl;
                receive("control", failure);
            }
            co_await sleep(backoff());
        }
        co_return std::string{};
    }

    net::awaitable<void> synchronize(Number origin) {
        auto& symbol = header.instrument.symbol;
        if (!recorder) {
            auto metadata = co_await request(origin, "/api/v3/exchangeInfo?symbol=" + symbol, false);
            if (origin != connection) {
                if (!metadata.empty()) receive("control", std::move(metadata), 1, origin);
                co_return;
            }
            header.instrument = precision(symbol, metadata);
            recorder.emplace(root / header.batch / symbol, header.instrument, header.batch, header.source);
            while (auto message = startup.pop()) deliver(*message);
            receive("control", std::move(metadata));
        }
        for (;;) {
            if (origin != connection) co_return;
            auto requested = round;
            auto snapshot = co_await request(origin, "/api/v3/depth?symbol=" + symbol + "&limit=1000", true);
            if (origin != connection && snapshot.empty()) co_return;
            if (origin == connection && round == requested) recovery.snapshot = elapsed();
            receive("snapshot", std::move(snapshot), requested, origin);
            if (origin != connection) co_return;
            if (book.reason != "old_snapshot" && book.reason != "waiting_snapshot") break;

        }
        requesting = false;
    }

    net::awaitable<void> poll() {
        net::steady_timer timer(transport.io);
        for (;;) {
            timer.expires_after(100ms);
            co_await timer.async_wait(net::use_awaitable);
            if (recorder) recorder->poll(elapsed());
            if (last_depth >= 0 && elapsed() - last_depth > (transport.fast ? 200 : 5000)) {
                std::cerr << header.instrument.symbol << " depth silent" << std::endl;
                receive("control", "depth silent");
                last_depth = -1;
            }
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
    Number rotate_ms = 0;
    if (argc >= 8 && std::string_view(argv[argc - 2]) == "--rotate-ms") {
        rotate_ms = units(argv[argc - 1], "1");
        if (rotate_ms < 50 || rotate_ms > 86400000) throw std::invalid_argument("invalid rotation");
        argc -= 2;
    }
    bool fail_dns = argc >= 7 && std::string_view(argv[argc - 1]) == "--mock-dns-error";
    if (fail_dns) --argc;
    bool fast = argc >= 7 && std::string_view(argv[argc - 1]) == "--mock-fast";
    if (fast) --argc;
    bool mock = argc == 6 && std::string_view(argv[3]) == "--mock";
    if (!mock && (rotate_ms || fail_dns || fast || !(argc == 4 && std::string_view(argv[3]) == "--authorized-binance")))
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
    transport.fast = fast;
    transport.fail_dns = fail_dns;
    if (rotate_ms) transport.rotation = milliseconds(rotate_ms);
    net::signal_set signals(io, SIGTERM, SIGINT);
    signals.async_wait([&](auto, int) { io.stop(); });
    net::steady_timer duration(io, milliseconds(duration_ms));
    if (duration_ms) duration.async_wait([&](auto) { io.stop(); });
    live.run(live.connect());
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
