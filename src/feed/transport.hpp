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

    net::awaitable<std::string> get(std::string path);
    net::awaitable<void> stream(std::string symbol, std::function<void(std::string, std::string)> receive);
};

} // namespace tick
