#include "replay/play.hpp"
#include "replay/csv.hpp"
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
struct Seek { Number ms; };

struct Playback {
    const std::string task_id = std::to_string(::getpid()) + "-" +
        std::to_string(system_clock::now().time_since_epoch().count());
    double speed = 1;
    bool paused = false, has_position = false;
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
                if (line.starts_with("seek ")) throw Seek{units(line.substr(5), "1")};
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

    void deliver(json::object view, Number at = -1) {
        // 定位时事件可早于目标，首条之前还没有事件。等待下一条从目标时刻起算。
        if (at < 0) {
            at = view.at("receive_ms").as_int64();
            if (!has_position && paused) output(state());
            wait_for_event(has_position && at > virtual_ms ? at - virtual_ms : 0);
        }
        has_position = true;
        record = view.at("record").as_int64();
        virtual_ms = at;
        output(state(), std::move(view));
    }
};

} // namespace

int play_command(int argc, char** argv) {
    Playback task;
    std::vector<json::object> samples;
    Number from = 0, to = std::numeric_limits<Number>::max();
    if (argc < 3) throw std::invalid_argument("usage: play DIR [--from MS] [--to MS] [--speed N|full] [--paused]");
    for (int i = 3; i < argc; ++i) {
        std::string_view key = argv[i];
        if (key == "--csv" && i + 4 < argc && samples.empty()) {
            Instrument instrument{argv[i+1], argv[i+3], argv[i+4]};
            samples = read_csv(argv[2], instrument, argv[i+2], "UTC", "ms");
            i += 4;
            continue;
        }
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
    task.virtual_ms = from;
    Number target = -1, begin = 1;
    Book book;
    auto restore = [&](Number time) {
        auto position = seek_recording(argv[2], time, &book);
        position.erase("known_bids");
        position.erase("known_asks");
        if (auto last = position.if_contains("last_verified")) position["record"] = *last;
        begin = position.at("record").as_int64() + 1;
        return position;
    };
    // 起点包含同一毫秒的所有记录，定位则已消费目标时刻的全部记录。
    if (samples.empty() && from > 0) restore(from - 1);
    for (;;) {
        auto accept = [&](json::object view) {
            auto time = view.at("receive_ms").as_int64();
            if (time >= from && time > target) task.deliver(std::move(view));
        };
        try {
            if (!samples.empty()) {
                Number index = 0;
                for (auto sample : samples) {
                    if (sample.at("sample_ms").as_int64() > to) break;
                    sample["record"] = ++index;
                    sample["receive_ms"] = sample.at("sample_ms");
                    accept(std::move(sample));
                }
            } else read_recording(argv[2], [&](const Header& header, const Message& msg) {
                if (msg.receive_ms > to) throw EndRange{};
                accept(recorded_view(book, header, msg));
            }, begin);
        } catch (Seek request) {
            if (request.ms < from || request.ms > to) throw std::invalid_argument("seek out of range");
            task.paused = true;
            target = request.ms;
            json::object position;
            if (samples.empty()) {
                position = restore(target);
            } else {
                Number index = 0;
                for (const auto& sample : samples) {
                    ++index;
                    if (sample.at("sample_ms") == target) {
                        position = sample;
                        position["record"] = index;
                        position["receive_ms"] = target;
                    }
                }
                if (position.empty()) throw std::invalid_argument("expected snapshot sample time");
            }
            task.deliver(std::move(position), target);
            continue;
        } catch (Stopped&) {
            task.output("stopped");
            return 0;
        } catch (EndRange&) {}
        break;
    }
    if (!task.record) throw std::runtime_error("no verified records in range");
    task.output("done");
    return 0;
}

} // namespace tick
