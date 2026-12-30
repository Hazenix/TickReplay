#include "dashboard/server.hpp"
#include "dashboard/jobs.hpp"
#include "app/pipeline.hpp"
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/detached.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/http.hpp>
#include <sys/resource.h>
#include <unistd.h>
#include <fstream>
#include <thread>

namespace tick {
extern const char page[];
namespace net = boost::asio;
namespace beast = boost::beast;
namespace http = beast::http;
namespace json = boost::json;
using net::ip::tcp;
using net::use_awaitable;
using namespace std::chrono;

static Number memory_bytes() {
#ifdef __linux__
    std::ifstream stat("/proc/self/statm");
    Number total, resident;
    if (stat >> total >> resident) return resident * sysconf(_SC_PAGESIZE);
#endif
    struct rusage usage{};
    getrusage(RUSAGE_SELF, &usage);
#ifdef __APPLE__
    return usage.ru_maxrss;
#else
    return usage.ru_maxrss * 1024L;
#endif
}

struct Dashboard::Server {
    net::io_context io;
    tcp::acceptor acceptor;
    const std::vector<Lane*>& lanes;
    Jobs jobs;
    Number revision = 0;
    size_t clients = 0;
    struct Sample {
        steady_clock::time_point at = steady_clock::now();
        Number received = 0;
        double rate = 0;
    };
    std::vector<Sample> samples;
    std::thread thread;

    Server(unsigned short port, const std::vector<Lane*>& lanes, const std::string& binary, const std::string& registry)
        : acceptor(io, {net::ip::address_v4::loopback(), port}), lanes(lanes), jobs(binary, registry), samples(lanes.size()) {}

    json::object snapshot() {
        auto now = duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
        std::error_code ec;
        auto space = std::filesystem::space(lanes.front()->dir.parent_path().parent_path(), ec);
        json::object view{{"alive", true}, {"mode", "live"}, {"task_id", lanes.front()->header.batch},
                           {"revision", ++revision}, {"now_ms", now}, {"cpu_seconds", double(std::clock()) / CLOCKS_PER_SEC},
                           {"rss_bytes", memory_bytes()}, {"free_bytes", ec ? nullptr : json::value(space.available)}};
        json::array symbols;
        for (size_t i = 0; i < lanes.size(); ++i) {
            auto state = lanes[i]->view(true);
            auto& sample = samples[i];
            auto received = state.at("received").as_int64();
            auto instant = steady_clock::now();
            duration<double> interval = instant - sample.at;
            if (interval >= 1s)
                sample = {instant, received, (received - sample.received) / interval.count()};
            state["rate"] = sample.rate;
            state["lag_records"] = received - state.at("verified").as_int64();
            state["age_ms"] = nullptr;
            if (auto last = state.if_contains("last_valid_ms"); last && last->as_int64())
                state["age_ms"] = std::max<Number>(0, now - last->as_int64());
            if (!state.contains("feature_ready")) state["feature_ready"] = false;
            if (state.at("valid").as_bool()) {
                for (std::string side : {"bid", "ask"}) {
                    json::array amounts;
                    __int128 total = 0;
                    for (const auto& level : state.at(side + "s").as_array()) {
                        total += level.at(1).as_int64();
                        amounts.emplace_back(total > UINT64_MAX ? json::value(nullptr) : json::value(uint64_t(total)));
                    }
                    state[side + "_cumulative"] = std::move(amounts);
                }
            }
            symbols.emplace_back(std::move(state));
        }
        view["symbols"] = std::move(symbols);
        return view;
    }

    net::awaitable<void> poll() {
        net::steady_timer timer(io);
        for (;;) {
            timer.expires_after(15ms);
            co_await timer.async_wait(use_awaitable);
            size_t peak = 0;
            for (auto* lane : lanes)
                peak = std::max({peak, lane->market.pressure_percent(), lane->disk.pressure_percent()});
            jobs.poll(peak);
        }
    }

    net::awaitable<void> events(beast::tcp_stream& stream, std::string id) {
        const std::string header = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n"
                                   "Cache-Control: no-store\r\nConnection: close\r\n\r\n";
        co_await net::async_write(stream, net::buffer(header), use_awaitable);
        net::steady_timer timer(io);
        for (;;) {
            // 每个客户端只保留当前一帧，写完才获取新的完整视图。
            json::object state;
            if (id.empty()) state = snapshot();
            else {
                auto job = jobs.find(id);
                if (!job) co_return;
                state = *job;
                state["revision"] = ++revision;
            }
            auto frame = "data: " + json::serialize(state) + "\n\n";
            stream.expires_after(2s);
            co_await net::async_write(stream, net::buffer(frame), use_awaitable);
            timer.expires_after(250ms);
            co_await timer.async_wait(use_awaitable);
        }
    }

    net::awaitable<void> session(beast::tcp_stream stream) {
        stream.expires_after(3s);
        beast::flat_buffer buffer;
        http::request_parser<http::string_body> parser;
        parser.body_limit(4096);
        co_await http::async_read(stream, buffer, parser, use_awaitable);
        auto request = parser.release();
        auto path = request.target();
        auto host = request[http::field::host];
        auto hostname = host.substr(0, host.find(':'));
        http::response<http::string_body> response(http::status::ok, 11);
        response.keep_alive(false);
        response.set(http::field::content_type, "application/json");
        response.set(http::field::cache_control, "no-store");
        if (hostname != "127.0.0.1" && hostname != "localhost") {
            response.result(http::status::forbidden);
            response.body() = R"({"error":"invalid host"})";
        } else if (request.method() == http::verb::get &&
                   (path == "/api/live" || path == "/metrics" || path == "/health")) {
            response.body() = json::serialize(snapshot());
        } else if (request.method() == http::verb::get && path == "/") {
            response.set(http::field::content_type, "text/html; charset=utf-8");
            response.set("Content-Security-Policy", "default-src 'none'; connect-src 'self'; "
                         "style-src 'unsafe-inline'; script-src 'unsafe-inline'; frame-ancestors 'none'");
            response.body() = page;
        } else if (request.method() == http::verb::get && path == "/api/jobs") {
            response.body() = json::serialize(jobs.list());
        } else if (request.method() == http::verb::post && (path == "/api/jobs" || path == "/api/control")) {
            if (request[http::field::origin] != "http://" + std::string(host) ||
                request["X-TickReplay-Session"] != jobs.token || request[http::field::content_type] != "application/json") {
                response.result(http::status::forbidden);
                response.body() = R"({"error":"invalid origin or session"})";
            } else try {
                auto input = json::parse(request.body());
                response.body() = json::serialize(path == "/api/jobs" ? jobs.create(input.as_object())
                                                                       : jobs.control(input.as_object()));
            } catch (const std::exception&) {
                response.result(http::status::bad_request);
                response.body() = R"({"error":"invalid offline request or inactive task"})";
            }
        } else if (request.method() == http::verb::get && path == "/events") {
            co_await events(stream, {});
            co_return;
        } else if (request.method() == http::verb::get && path.starts_with("/events?task_id=") &&
                   jobs.find(std::string(path.substr(16)))) {
            co_await events(stream, std::string(path.substr(16)));
            co_return;
        } else {
            response.result(http::status::not_found);
            response.body() = R"({"error":"not found"})";
        }
        response.prepare_payload();
        co_await http::async_write(stream, response, use_awaitable);
    }

    net::awaitable<void> listen() {
        for (;;) {
            auto socket = co_await acceptor.async_accept(use_awaitable);
            if (clients >= 64) continue;
            ++clients;
            net::co_spawn(io, session(beast::tcp_stream(std::move(socket))),
                          [this](std::exception_ptr) { --clients; });
        }
    }
};

Dashboard::Dashboard(unsigned short port, const std::vector<Lane*>& lanes, const std::string& binary, const std::string& registry) {
    if (!port) return;
    server = std::make_unique<Server>(port, lanes, binary, registry);
    if (!registry.empty()) net::co_spawn(server->io, server->poll(), net::detached);
    net::co_spawn(server->io, server->listen(), net::detached);
    server->thread = std::thread([this] { server->io.run(); });
}

Dashboard::~Dashboard() {
    if (!server) return;
    server->io.stop();
    server->thread.join();
}

} // namespace tick
