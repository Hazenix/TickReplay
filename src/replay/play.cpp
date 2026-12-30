#include "replay/play.hpp"
#include "recording/recording.hpp"
#include <chrono>
#include <iostream>
#include <limits>
#include <poll.h>
#include <cmath>
#include <unistd.h>

namespace tick {
namespace {
namespace json = boost::json;
using namespace std::chrono;

double speed_value(std::string_view value) {
    if (value == "full") return 0;
    auto speed = units(value, "0.001") / 1000.0;
    if (speed <= 0) throw std::invalid_argument("expected positive speed or full");
    return speed;
}

struct EndRange {};
struct Stopped {};

struct Playback {
    const std::string task_id = std::to_string(::getpid()) + "-" +
        std::to_string(system_clock::now().time_since_epoch().count());
    double speed = 1;
    bool paused = false;
    pollfd input{STDIN_FILENO, POLLIN, 0};
    std::string commands;
    Number record = 0, virtual_ms = 0;

    void output(std::string_view state, json::object view = {}) const {
        view.erase("raw");
        view["kind"] = view.empty() ? "state" : "event";
        view["state"] = state;
        view["mode"] = "replay";
        view["task_id"] = task_id;
        view["record"] = record;
        view["virtual_ms"] = virtual_ms;
        view["speed"] = speed ? json::value(speed) : json::value("full");
        std::cout << json::serialize(view) << std::endl;
    }

    const char* state() const { return paused ? "paused" : "running"; }

    void wait_for_event(Number delay) {
        double remaining = delay;
        for (;;) {
            auto end = commands.find('\n');
            if (end != commands.npos) {
                auto line = commands.substr(0, end);
                commands.erase(0, end + 1);
                if (line == "stop") throw Stopped{};
                if (line == "pause") paused = true;
                else if (line == "resume") paused = false;
                else if (line == "step") {
                    paused = true;
                    return;
                } else if (line.starts_with("speed ")) speed = speed_value(line.substr(6));
                else if (line != "status") throw std::invalid_argument("unknown replay control");
                output(state());
                continue;
            }
            if (commands.size() > 128) throw std::invalid_argument("control line too long");
            if (paused && input.fd < 0) throw Stopped{};
            int timeout = paused ? -1 : (speed ? int(std::min(60000.0, std::ceil(remaining / speed))) : 0);
            auto start = steady_clock::now();
            auto ready = ::poll(&input, 1, timeout);
            // 只改变现实等待，事件和模拟超时始终使用原始时间戳。
            if (!paused) {
                duration<double, std::milli> elapsed = steady_clock::now() - start;
                remaining = std::max(0.0, remaining - elapsed.count() * speed);
            }
            if (ready < 0 && errno == EINTR) continue;
            if (ready < 0) throw std::system_error(errno, std::generic_category(), "poll");
            if (!ready) {
                if (!speed || !remaining) return;
                continue;
            }
            char buffer[128];
            auto size = ::read(input.fd, buffer, sizeof(buffer));
            if (size < 0 && errno == EINTR) continue;
            if (size < 0) throw std::system_error(errno, std::generic_category(), "read control");
            if (!size) input.fd = -1;
            else commands.append(buffer, size);
        }
    }

    void deliver(const Message& msg, json::object view) {
        if (!record && paused) output(state());
        wait_for_event(record && msg.receive_ms > virtual_ms ? msg.receive_ms - virtual_ms : 0);
        record = msg.record;
        virtual_ms = msg.receive_ms;
        output(state(), std::move(view));
    }
};

} // namespace

int play_command(int argc, char** argv) {
    Playback task;
    Number from = 0, to = std::numeric_limits<Number>::max();
    if (argc < 3) throw std::invalid_argument("usage: play DIR [--from MS] [--to MS] [--speed N|full] [--paused]");
    for (int i = 3; i < argc; ++i) {
        std::string_view key = argv[i];
        if (key == "--paused") {
            task.paused = true;
            continue;
        }
        if (++i >= argc) throw std::invalid_argument("missing play option value");
        if (key == "--from") from = units(argv[i], "1");
        else if (key == "--to") to = units(argv[i], "1");
        else if (key == "--speed") task.speed = speed_value(argv[i]);
        else throw std::invalid_argument("invalid play option");
    }
    if (from > to) throw std::invalid_argument("invalid playback range");
    Book book;
    try {
        read_recording(argv[2], [&](const Header& header, const Message& msg) {
            if (msg.receive_ms > to) throw EndRange{};
            // 区间前的消息仅用于恢复同步状态和预热，不参与等待或展示。
            auto view = recorded_view(book, header, msg);
            if (msg.receive_ms >= from) task.deliver(msg, std::move(view));
        });
    } catch (Stopped&) {
        task.output("stopped");
        return 0;
    } catch (EndRange&) {}
    if (!task.record) throw std::runtime_error("no verified records in range");
    task.output("done");
    return 0;
}

} // namespace tick
