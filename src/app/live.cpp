#include "app/live.hpp"
#include "dashboard/server.hpp"
#include "feed/transport.hpp"
#include "app/pipeline.hpp"
#include "app/service.hpp"
#include <boost/asio/post.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/signal_set.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <deque>
#include <csignal>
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

struct Live {
    Transport& transport;
    Lane lane;
    Number sequence = 0, connection = 1, round = 1;
    bool requesting = false, refreshing = false;
    steady_clock::time_point next_refresh{};
    std::string failure;
    std::mt19937 random{std::random_device{}()};
    unsigned attempts = 0;
    Number last_depth = -1;

    Live(Transport& transport, const std::filesystem::path& root, Header header, LaneLimits limits)
        : transport(transport), lane(root, std::move(header), limits) {
        lane.sync = [this](Number source, Number target, bool valid, DepthRequest goal) {
            net::post(this->transport.io, [this, source, target, valid, goal] {
                if (source != connection || target < round) return;
                if (target > round) requesting = false;
                round = target;
                if (valid) {
                    attempts = 0;
                    failure.clear();
                }
                if (goal == DepthRequest::initial && !requesting) {
                    requesting = true;
                    run(synchronize(connection, round));
                } else if (goal == DepthRequest::refresh) try_refresh();
            });
        };
    }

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
            lane.attempted = elapsed();
            try {
                co_await transport.stream(lane.header.instrument.symbol, [this](auto type, auto payload) {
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
            lane.event("reconnect", sequence, {{"reason", failure}, {"retry_ms", delay.count()}});
            co_await sleep(delay);
        }
    }

    Number elapsed() const { return lane.elapsed_us() / 1000; }

    void run(net::awaitable<void> task) {
        net::co_spawn(transport.io, std::move(task), [this](std::exception_ptr error) {
            if (!error) return;
            try {
                std::rethrow_exception(error);
            } catch (const std::exception& exception) {
                failure = exception.what();
                if (transport.denied) transport.io.stop();
                else {
                    lane.event("channel_failed", sequence, {{"reason", failure}});
                    receive("disconnect", failure);
                    requesting = false;
                }
            }
        });
    }

    void receive(std::string type, std::string raw, Number response_round = 0, Number origin = 0) {
        auto now = duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
        auto ingress = lane.elapsed_us();
        auto message = std::make_shared<const Message>(Message{++sequence, now, origin ? origin : connection,
            response_round ? response_round : round, std::move(type), std::move(raw), ingress / 1000, ingress});
        if (!lane.enqueue(message)) {
            ++round;
            if (lane.ready) requesting = false;
        }
        if (!requesting && !lane.ready && message->type == "delta") {
            requesting = true;
            run(synchronize(connection, round));
        }
    }

    std::string depth_path() const {
        return "/api/v3/depth?symbol=" + lane.header.instrument.symbol + "&limit=1000";
    }

    void try_refresh() {
        // 网络线程独占共享额度。存在待同步请求时直接让出，不积压过期的补深任务。
        auto now = steady_clock::now();
        if (requesting || refreshing || transport.pending_snapshots || now < next_refresh ||
            now < transport.next_snapshot || now < transport.blocked_until) return;
        transport.reserve_snapshot(now);
        next_refresh = now + (transport.fast ? 1s : 30s);
        refreshing = true;
        run(refresh_depth(connection, round));
    }

    net::awaitable<void> refresh_depth(Number origin, Number requested) {
        std::string snapshot;
        try {
            snapshot = co_await transport.get(depth_path());
        } catch (const std::exception& error) {
            if (transport.denied) throw;
            // 可选请求失败不触发重连或立即重试，429 仍冻结全局额度。
            lane.event("refresh_failed", sequence, {{"reason", error.what()}});
            receive("control", error.what(), requested, origin);
            refreshing = false;
            co_return;
        }
        receive("snapshot", std::move(snapshot), requested, origin);
        refreshing = false;
    }

    net::awaitable<std::string> request(Number origin, std::string path, Number requested = 0) {
        while (origin == connection && (!requested || requested == round)) {
            auto now = steady_clock::now();
            auto allowed = transport.blocked_until;
            if (requested) allowed = std::max(allowed, transport.next_snapshot);
            if (allowed > now) {
                co_await sleep(ceil<milliseconds>(allowed - now));
                continue;
            }
            if (requested) transport.reserve_snapshot(now);
            try {
                auto response = co_await transport.get(path);
                if (!requested && origin == connection) {
                    // HTTP 200 也可能缺少该标的。保存原文，只重试这条连接的元数据。
                    try {
                        auto instrument = precision(lane.header.instrument.symbol, response);
                        lane.header.instrument.tick = std::move(instrument.tick);
                        lane.header.instrument.step = std::move(instrument.step);
                    } catch (const std::exception&) {
                        receive("control", std::move(response));
                        throw;
                    }
                }
                co_return response;
            } catch (const std::exception& exception) {
                if (transport.denied) throw;
                if (origin != connection || (requested && requested != round)) break;
                failure = exception.what();
                lane.event("request_failed", sequence, {{"reason", failure}, {"endpoint", path}});
                receive("control", failure);
            }
            co_await sleep(backoff());
        }
        co_return std::string{};
    }

    net::awaitable<void> synchronize(Number origin, Number requested) {
        auto& symbol = lane.header.instrument.symbol;
        if (!lane.ready) {
            auto metadata = co_await request(origin, "/api/v3/exchangeInfo?symbol=" + symbol);
            if (origin != connection) {
                if (!metadata.empty()) receive("control", std::move(metadata), 1, origin);
                co_return;
            }
            requesting = false;
            lane.ready = true;
            receive("control", std::move(metadata));
        } else {
            ++transport.pending_snapshots;
            auto snapshot = co_await request(origin, depth_path(), requested);
            --transport.pending_snapshots;
            bool current = origin == connection && requested == round;
            if (current) next_refresh = steady_clock::now() + (transport.fast ? 500ms : 5s);
            if (current || !snapshot.empty()) receive("snapshot", std::move(snapshot), requested, origin);
        }
        if (origin == connection && requested == round) requesting = false;
    }

    net::awaitable<void> poll() {
        net::steady_timer timer(transport.io);
        for (;;) {
            timer.expires_after(100ms);
            co_await timer.async_wait(net::use_awaitable);
            if (last_depth >= 0 && elapsed() - last_depth > (transport.fast ? 200 : 5000)) {
                lane.event("depth silent", sequence);
                receive("control", "depth silent");
                last_depth = -1;
            }
        }
    }
};

int live_command(int argc, char** argv) {
    bool mock = argc >= 6 && std::string_view(argv[3]) == "--mock";
    if (!mock && !(argc >= 4 && std::string_view(argv[3]) == "--authorized-binance"))
        throw std::invalid_argument("live ROOT (--mock PORT CA | --authorized-binance) [--all] [--duration-ms N]. "
                                    "Confirm user and server regions, data use and retention before real access.");
    Number duration_ms = 0;
    bool all = false;
    std::string registry;
    unsigned short web_port = 0;
    LaneLimits limits;
    net::io_context io;
    net::ssl::context tls(net::ssl::context::tls_client);
    tls.set_verify_mode(net::ssl::verify_peer);
    if (mock) {
        auto port = units(argv[4], "1");
        if (!port || port > 65535) throw std::invalid_argument("invalid mock port");
        tls.load_verify_file(argv[5]);
    } else tls.set_default_verify_paths();
    Transport transport{io, tls, mock ? argv[4] : ""};
    for (int i = mock ? 6 : 4; i < argc; ++i) {
        std::string_view key = argv[i];
        auto positive = [&](Number max) {
            if (++i == argc) throw std::invalid_argument("missing option value");
            Number value = units(argv[i], "1");
            if (value <= 0 || value > max) throw std::invalid_argument("invalid " + std::string(key));
            return value;
        };
        if (key == "--all") all = true;
        else if (key == "--datasets") {
            if (++i == argc || !registry.empty()) throw std::invalid_argument("expected one dataset registry");
            registry = argv[i];
        }
        else if (key == "--web") web_port = positive(65535);
        else if (key == "--duration-ms") duration_ms = positive(604800000);
        else if (mock && key == "--mock-measure") {
            if (++i == argc) throw std::invalid_argument("expected disk or memory");
            limits.measure = argv[i];
            if (limits.measure != "disk" && limits.measure != "memory")
                throw std::invalid_argument("expected disk or memory");
        }
        else if (mock && key == "--mock-fast") transport.fast = true;
        else if (mock && key == "--mock-dns-error") transport.fail_dns = true;
        else if (mock && key == "--mock-market-limit") limits.market_capacity = positive(4096);
        else if (mock && key == "--mock-market-ms") limits.market_delay_ms = positive(5000);
        else if (mock && key == "--mock-outage") {
            if (++i >= argc) throw std::invalid_argument("missing storage failure");
            limits.failure = argv[i];
            limits.stop_at = positive(1000000000);
            limits.resume_at = positive(1000000000);
            if (limits.stop_at >= limits.resume_at || (limits.failure != "low_space" &&
                limits.failure != "disk_full" && limits.failure != "sync_failed"))
                throw std::invalid_argument("invalid mock storage failure or interval");
        }
        else if (mock && key == "--mock-disk-limit") limits.disk_capacity = positive(4096);
        else if (mock && key == "--mock-disk-ms") limits.disk_delay_ms = positive(5000);
        else if (mock && key == "--rotate-ms") transport.rotation = milliseconds(positive(86400000));
        else throw std::invalid_argument("unknown live option " + std::string(key));
    }
    if (!limits.measure.empty() && (all || limits.stop_at))
        throw std::invalid_argument("measurement requires a single mock feed without an outage");
    CaptureLock lock(argv[2]);
    auto batch = preflight(argv[2]);
    std::deque<Live> live;
    std::vector<Lane*> lanes;
    for (auto symbol : {"BTCUSDT", "ETHUSDT", "SOLUSDT"}) {
        Header metadata{Instrument{symbol}, batch, mock ? "mock" : "binance_spot"};
        auto& channel = live.emplace_back(transport, argv[2], metadata, live.empty() ? limits : LaneLimits{});
        lanes.push_back(&channel.lane);
        channel.run(channel.connect());
        channel.run(channel.poll());
        if (!all) break;
    }
    net::signal_set signals(io, SIGTERM, SIGINT);
    bool stopping = false;
    auto stop = [&] {
        if (stopping) return;
        stopping = true;
        for (auto& channel : live) {
            channel.lane.connected = false;
            if (channel.lane.ready)
                channel.receive("disconnect", channel.failure.empty() ? "stopped" : channel.failure);
        }
        io.stop();
    };
    signals.async_wait([&](auto, int) { stop(); });
    net::steady_timer duration(io, milliseconds(duration_ms));
    if (duration_ms) duration.async_wait([&](auto) { stop(); });
    {
        Dashboard dashboard(web_port, lanes, argv[0], registry);
        run_workers(lanes, [&] {
            io.run();
            stop();
        });
    }
    bool failed = false;
    for (auto& channel : live) {
        failed |= !channel.failure.empty();
        channel.lane.report_samples();
        channel.lane.event("shutdown", channel.sequence, {{"received", channel.sequence},
            {"reason", channel.failure}, {"needs_check", channel.lane.limits.measure != "memory" && channel.sequence > channel.lane.verified}});
    }
    if (transport.denied) return 77;
    return failed ? 1 : 0;
}

} // namespace tick
