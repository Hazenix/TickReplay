#include "feed/transport.hpp"
#include <boost/asio/connect.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/ssl/host_name_verification.hpp>
#include <boost/asio/ssl/stream.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <boost/beast/core/buffers_to_string.hpp>
#include <boost/beast/core/flat_buffer.hpp>
#include <boost/beast/http.hpp>
#include <boost/beast/websocket.hpp>
#include <boost/beast/websocket/ssl.hpp>

namespace tick {
namespace beast = boost::beast;
namespace http = beast::http;
namespace ws = beast::websocket;
namespace ssl = net::ssl;
using net::ip::tcp;
using net::use_awaitable;
using namespace std::chrono_literals;

struct Link : std::enable_shared_from_this<Link> {
    tcp::resolver resolver;
    ssl::stream<tcp::socket> socket;
    net::steady_timer deadline;
    std::string host;
    std::string stage;
    bool expired = false;

    Link(Transport& transport, std::string domain)
        : resolver(transport.io), socket(transport.io, transport.tls), deadline(transport.io),
          host(transport.mock_port.empty() ? domain : "localhost") {}

    void watch(std::string name, std::chrono::seconds timeout = 10s) {
        stage = std::move(name);
        deadline.expires_after(timeout);
        deadline.async_wait([weak = weak_from_this()](boost::system::error_code error) {
            auto link = weak.lock();
            if (error || !link || link->deadline.expiry() > std::chrono::steady_clock::now()) return;
            link->expired = true;
            link->resolver.cancel();
            boost::system::error_code ignored;
            link->socket.next_layer().close(ignored);
        });
    }

    net::awaitable<void> connect(const std::string& mock_port) {
        watch("DNS");
        auto endpoints = co_await resolver.async_resolve(mock_port.empty() ? host : "127.0.0.1",
                                                        mock_port.empty() ? "443" : mock_port, use_awaitable);
        watch("TCP");
        co_await net::async_connect(socket.next_layer(), endpoints, use_awaitable);
        watch("TLS");
        if (!SSL_set_tlsext_host_name(socket.native_handle(), host.c_str()))
            throw std::runtime_error("SNI failed");
        socket.set_verify_callback(ssl::host_name_verification(host));
        co_await socket.async_handshake(ssl::stream_base::client, use_awaitable);
    }

    std::runtime_error failure(const std::exception& error) const {
        return std::runtime_error(stage + (expired ? " timeout: " : ": ") + error.what());
    }
};

net::awaitable<std::string> Transport::get(std::string path) {
    auto link = std::make_shared<Link>(*this, "data-api.binance.vision");
    try {
        co_await link->connect(mock_port);
        link->watch("HTTPS " + path);
        http::request<http::empty_body> request(http::verb::get, path, 11);
        request.set(http::field::host, link->host);
        request.keep_alive(false);
        co_await http::async_write(link->socket, request, use_awaitable);
        beast::flat_buffer buffer;
        http::response_parser<http::string_body> parser;
        parser.body_limit(4 * 1024 * 1024);
        co_await http::async_read(link->socket, buffer, parser, use_awaitable);
        auto response = parser.release();
        if (response.result() != http::status::ok)
            throw std::runtime_error("HTTP " + std::to_string(response.result_int()));
        co_return std::move(response.body());
    } catch (const std::exception& error) {
        throw link->failure(error);
    }
}

net::awaitable<void> Transport::stream(std::string symbol,
                                      std::function<void(std::string, std::string)> receive) {
    auto link = std::make_shared<Link>(*this, "data-stream.binance.vision");
    try {
        co_await link->connect(mock_port);
        link->watch("WebSocket handshake");
        ws::stream<ssl::stream<tcp::socket>&> socket(link->socket);
        socket.read_message_max(4 * 1024 * 1024);
        for (auto& letter : symbol) letter = std::tolower(static_cast<unsigned char>(letter));
        co_await socket.async_handshake(link->host, "/ws/" + symbol + "@depth@100ms", use_awaitable);
        receive("connect", "subscribed");
        beast::flat_buffer buffer;
        link->watch("first depth");
        socket.control_callback([&](ws::frame_type, auto) {
            if (link->stage == "read") link->watch("read", 75s);
        });
        while (true) {
            co_await socket.async_read(buffer, use_awaitable);
            if (!socket.got_text()) throw std::runtime_error("expected text frame");
            receive("delta", beast::buffers_to_string(buffer.data()));
            buffer.consume(buffer.size());
            link->watch("read", 75s);
        }
    } catch (const std::exception& error) {
        throw link->failure(error);
    }
}

} // namespace tick
