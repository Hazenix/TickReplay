#pragma once
#include <boost/asio/awaitable.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/ssl/context.hpp>
#include <functional>

namespace tick {
namespace net = boost::asio;

struct Transport {
    net::io_context& io;
    net::ssl::context& tls;
    std::string mock_port;
    bool fast = false;
    bool denied = false;
    bool fail_dns = false;
    std::chrono::milliseconds rotation = std::chrono::hours(23);
    std::chrono::steady_clock::time_point blocked_until{}, next_snapshot{};

    unsigned pending_snapshots = 0;
    void reserve_snapshot(std::chrono::steady_clock::time_point now) {
        next_snapshot = now + std::chrono::milliseconds(fast ? 50 : 1000);
    }

    void check_status(unsigned status, std::string_view retry_after);

    net::awaitable<std::string> get(std::string path);
    net::awaitable<void> stream(std::string symbol, std::function<void(std::string, std::string)> receive);
};

} // namespace tick
