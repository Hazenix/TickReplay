#include "dashboard/jobs.hpp"
#include "app/service.hpp"
#include "recording/recording.hpp"
#include "replay/csv.hpp"
#include <openssl/rand.h>
#include <algorithm>
#include <csignal>
#include <spawn.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <fcntl.h>
#include <unistd.h>

extern char** environ;

namespace tick {
namespace json = boost::json;
namespace fs = std::filesystem;

static std::string random_id() {
    unsigned char bytes[16];
    if (RAND_bytes(bytes, sizeof bytes) != 1) throw std::runtime_error("failed to generate token");
    std::string id;
    constexpr auto hex = "0123456789abcdef";
    for (auto byte : bytes) {
        id += hex[byte >> 4];
        id += hex[byte & 15];
    }
    return id;
}

static void check(bool ok) {
    if (!ok) throw std::invalid_argument("invalid offline request");
}

static std::string field(const json::object& input, std::string_view key) {
    const auto& value = input.at(key).as_string();
    check(!value.empty() && value.find('\0') == value.npos);
    return std::string(value);
}

Jobs::Jobs(std::string binary, const std::string& registry)
    : token(random_id()), binary(std::move(binary)) {
    if (registry.empty()) return;
    check(fs::file_size(registry) <= 128 * 1024);
    std::ifstream stream(registry);
    auto items = json::parse(std::string(std::istreambuf_iterator<char>(stream), {}));
    for (const auto& item : items.as_array()) {
        const auto& entry = item.as_object();
        auto id = field(entry, "id"), type = field(entry, "type"), symbol = field(entry, "symbol");
        check(!arguments.contains(id) && id.size() <= 64 &&
              id.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-") == id.npos);
        auto path = fs::path(registry).parent_path() / field(entry, "path");
        std::vector<std::string> args{path.string()};
        json::object data{{"id", id}, {"type", type}, {"symbol", symbol}};
        try {
            if (type == "csv") {
                Instrument instrument{symbol, field(entry,"tick"), field(entry,"step")};
                auto market = field(entry,"market");
                args.insert(args.end(), {"--csv", symbol, market, instrument.tick, instrument.step});
                auto samples = read_csv(path.string(), instrument, market, "UTC", "ms");
                data["from"] = samples.front().at("sample_ms");
                data["to"] = samples.back().at("sample_ms");
                json::array times;
                for (const auto& sample : samples) {
                    sample_times[id].push_back(sample.at("sample_ms").as_int64());
                    if (times.size() < 1024) times.push_back(sample.at("sample_ms"));
                }
                data["samples"] = std::move(times);
                data["count"] = samples.size();
                data["source"] = "external_snapshot";
            } else {
                check(type == "recording");
                json::array segments;
                auto info = inspect_recording(path, true, 0, 0, &segments);
                data["status"] = info.at("status") == "unsealed" && !segments.empty()
                    ? segments.back().at("status") : info.at("status");
                data["segments"] = std::move(segments);
                data["recording_gaps"] = info.at("recording_gaps");
                data["recording_gap_reasons"] = info.at("recording_gap_reasons");
                if (auto unknown = info.if_contains("unknown")) data["unknown"] = *unknown;
                Book book;
                bool usable = false, snapshot = false;
                Number connection = -1, round = -1;
                std::vector<Delta> targets;
                read_recording(path, [&](const Header& header, const Message& message) {
                    check(header.instrument.symbol == symbol);
                    if (!data.contains("from")) {
                        data["from"] = message.receive_ms;
                        data["source"] = header.source;
                    }
                    data["to"] = message.receive_ms;
                    auto view = recorded_view(book, header, message);
                    usable |= book.valid;
                    if (view.contains("recording_gap_first")) snapshot = false;
                    if (message.type == "snapshot") snapshot = true;
                    if (message.type == "delta" && view.at("disposition") != "invalid") {
                        if (!targets.empty() && targets.back().record == message.record - 1 &&
                            connection == message.connection && round == message.round)
                            targets.back().adjacent = true;
                        targets.push_back({message.record, message.receive_ms, snapshot, false});
                        connection = message.connection;
                        round = message.round;
                        if (snapshot && !data.contains("suggested_record")) data["suggested_record"] = message.record;
                    }
                    data["gaps"] = std::move(view.at("gaps"));
                });
                check(usable);
                if (!targets.empty()) {
                    data["first_delta"] = targets.front().record;
                    data["last_delta"] = targets.back().record;
                    if (!data.contains("suggested_record")) data["suggested_record"] = targets.front().record;
                    deltas.emplace(id, std::move(targets));
                }
            }
        } catch (const std::exception&) {
            // 单份无深度、未封存或损坏的数据不能阻断实时采集。
            json::object unavailable{{"id", id}, {"type", type}};
            if (auto status = data.if_contains("status")) unavailable["status"] = *status;
            if (auto segments = data.if_contains("segments")) unavailable["segments"] = std::move(*segments);
            rejected.emplace_back(std::move(unavailable));
            continue;
        }
        datasets.emplace_back(std::move(data));
        arguments.emplace(id, std::move(args));
    }
}

void Jobs::Child::launch(std::vector<std::string> args) {
#ifdef __linux__
    args.insert(args.end(), {"--managed-by", std::to_string(getpid())});
#endif
    std::vector<char*> argv;
    for (auto& arg : args) argv.push_back(arg.data());
    argv.push_back(nullptr);
    int sockets[2];
    check(socketpair(AF_UNIX, SOCK_STREAM, 0, sockets) == 0);
    channel = sockets[0];
    posix_spawn_file_actions_t actions;
    posix_spawnattr_t attr;
    int error = posix_spawn_file_actions_init(&actions);
    if (!error) {
        error = posix_spawnattr_init(&attr);
        if (!error) {
            error = posix_spawn_file_actions_adddup2(&actions, sockets[1], STDIN_FILENO);
            if (!error) error = posix_spawn_file_actions_adddup2(&actions, sockets[1], STDOUT_FILENO);
#ifdef __APPLE__
            if (!error) error = posix_spawnattr_setflags(&attr, POSIX_SPAWN_CLOEXEC_DEFAULT);
#else
            if (!error) error = posix_spawn_file_actions_addclosefrom_np(&actions, 3);
#endif
            if (!error) error = posix_spawnp(&pid, argv.front(), &actions, &attr, argv.data(), environ);
            posix_spawnattr_destroy(&attr);
        }
        posix_spawn_file_actions_destroy(&actions);
    }
    close(sockets[1]);
    check(!error && fcntl(channel, F_SETFL, O_NONBLOCK) == 0);
}

Jobs::Child::~Child() {
    if (channel >= 0) close(channel);
    if (pid <= 0) return;
    kill(pid, SIGKILL);
    while (waitpid(pid, nullptr, 0) < 0 && errno == EINTR) {}
}

void Jobs::Child::stop(std::string reason) {
    if (pid <= 0) return;
    kill(pid, SIGKILL);
    state["state"] = reason == "user" ? "stopped" : "failed";
    state["reason"] = reason;
}

void Jobs::Child::update(json::object event) {
    check(event.at("mode") == state.at("mode"));
    if (event.at("kind") == "event") {
        check(event.at("symbol") == state.at("symbol"));
        event["task_id"] = state.at("task_id");
    }
    if (state.at("mode") == "fault") {
        check(event.at("symbol") == state.at("symbol"));
        if (event.at("kind") == "summary") {
            state["summary"] = std::move(event);
            state["state"] = "done";
            return;
        }
        auto& moments = state.at("moments").as_array();
        if (!event.at("milestones").as_array().empty() && moments.size() < 12)
            moments.push_back(event);
        state["record"] = event.at("source_record");
        state["virtual_ms"] = event.at("virtual_ms");
        state["state"] = "running";
    } else {
        for (auto key : {"state", "record", "virtual_ms", "speed"}) state[key] = event.at(key);
    }
    if (event.at("kind") == "event") state["view"] = std::move(event);
}

void Jobs::Child::read_output() {
    // 每轮有上限。全速播放时用 socket 背压，不在看板堆积历史视图。
    for (int i = 0; i < 8; ++i) {
        char chunk[16384];
        auto length = read(channel, chunk, sizeof chunk);
        if (length < 0 && (errno == EAGAIN || errno == EINTR)) return;
        if (length <= 0) {
            int status;
            if (waitpid(pid, &status, WNOHANG) != pid) return;
            close(channel);
            channel = -1;
            pid = -1;
            if (state.contains("reason")) return;
            if (!WIFEXITED(status) || WEXITSTATUS(status) || state.at("state") != "done") {
                state["state"] = "failed";
                state["reason"] = WIFSIGNALED(status) ? "signal " + std::to_string(WTERMSIG(status))
                                                      : "exit " + std::to_string(WEXITSTATUS(status));
            }
            return;
        }
        if (state.contains("reason")) continue;
        pending.append(chunk, length);
        size_t consumed = 0;
        while (true) {
            auto end = pending.find('\n', consumed);
            if (end == pending.npos) break;
            update(json::parse(std::string_view(pending).substr(consumed, end - consumed)).as_object());
            consumed = end + 1;
        }
        pending.erase(0, consumed);
        check(pending.size() <= 1024 * 1024);
    }
}

void Jobs::Child::throttle(bool pause, size_t pressure) {
    using namespace std::chrono;
    bool stopped = pid <= 0 || state.contains("reason");
    pause = pause && !stopped && state.at("state") != "done";
    if (pause == state.at("throttled").as_bool()) return;
    // 仅操作尚未 waitpid 回收的直接子进程，保留用户暂停和故障虚拟时钟。
    if (!stopped && kill(pid, pause ? SIGSTOP : SIGCONT) < 0)
        throw std::system_error(errno, std::generic_category(), "offline throttle");
    state["throttled"] = pause;
    if (pause) suspended = steady_clock::now();
    else state["throttle_ms"] = duration_cast<milliseconds>(steady_clock::now() - suspended).count();
    log_event({{"event", pause ? "offline_throttled" : stopped ? "offline_ended" : "offline_resumed"},
               {"task_id", state.at("task_id")}, {"record", state.at("record")},
               {"queue_percent", pressure}, {"duration_ms", pause ? 0 : state.at("throttle_ms").as_int64()}});
}

void Jobs::poll(size_t pressure) {
    // 连续两次高水位才让行，降到四分之一后再继续，防止频繁启停。
    if (pressure <= 25) congested = false;
    if (high && pressure >= 75) congested = true;
    high = pressure >= 75;
    for (auto& child : children) {
        if (child.pid <= 0) continue;
        try {
            child.read_output();
            child.throttle(congested, pressure);
        } catch (const std::exception&) {
            child.stop("invalid child output");
        }
    }
}

const json::object* Jobs::find(const std::string& id) const {
    for (const auto& child : children)
        if (child.state.at("task_id").as_string() == id) return &child.state;
    return nullptr;
}

json::object Jobs::list() const {
    json::array jobs;
    for (const auto& child : children) jobs.push_back(child.state);
    return {{"session", token}, {"datasets", datasets}, {"rejected", rejected}, {"jobs", std::move(jobs)}};
}

void Jobs::append_fault(const json::object& input, std::vector<std::string>& args) const {
    const auto& plan = input.at("plan").as_object();
    auto action = field(plan, "action"), recovery = field(plan, "recovery");
    auto seed = plan.at("seed").as_int64(), record = plan.at("record").as_int64();
    check(seed >= 0 && record > 0 && (recovery == "recorded" || recovery == "simulated"));
    check(action == "drop" || action == "duplicate" || action == "reorder" || action == "delay" ||
          action == "disconnect" || action == "late-snapshot" || action == "rate-limit" || action == "timeout");
    // 只查登记时扫描出的封存增量，HTTP 线程无需为用户输入重读整个目录。
    const auto& targets = deltas.at(field(input, "dataset"));
    auto target = std::lower_bound(targets.begin(), targets.end(), record,
        [](const Delta& delta, Number at) { return delta.record < at; });
    auto to = input.at("to").as_int64();
    check(target != targets.end() && target->record == record &&
          target->receive_ms >= input.at("from").as_int64() && target->receive_ms <= to);
    if (action == "late-snapshot") check(target->past_snapshot);
    if (action == "reorder") check(target->adjacent && std::next(target)->receive_ms <= to);
    if (action == "timeout") check(recovery == "recorded");

    args.insert(args.begin(), {binary, "fault"});
    args.insert(args.end(), {field(input, "symbol"), action, std::to_string(record), "--seed",
                             std::to_string(seed), "--recovery", recovery});
    if (plan.size() == 4) return;
    check(plan.size() == 5);
    std::string option = action == "delay" ? "delay" : action == "rate-limit" ? "retry" :
                         action == "timeout" ? "timeout" : "";
    check(!option.empty());
    auto value = plan.at(option + "_ms").as_int64();
    check(value > 0 && value <= std::numeric_limits<Number>::max() - target->receive_ms);
    args.insert(args.end(), {"--" + option + "-ms", std::to_string(value)});
}

json::object Jobs::create(const json::object& input) {
    auto id = field(input, "dataset");
    auto found = std::find_if(datasets.begin(), datasets.end(), [&](const auto& item){ return item.at("id").as_string() == id; });
    check(found != datasets.end() && found->at("symbol") == input.at("symbol"));

    auto from = input.at("from").as_int64(), to = input.at("to").as_int64();
    check(from <= to && from >= found->at("from").as_int64() && to <= found->at("to").as_int64());
    if (auto found = sample_times.find(id); found != sample_times.end()) {
        auto& times = found->second;
        auto first = std::lower_bound(times.begin(), times.end(), from);
        check(first != times.end() && *first <= to);
    }
    auto args = arguments.at(id);
    if (input.at("mode") == "fault") {
        check(input.size() == 6 && found->at("type") == "recording");
        append_fault(input, args);
    } else {
        check(input.size() == 5 && input.at("mode") == "replay");
        args.insert(args.begin(), {binary, "play"});
        args.push_back("--paused");
    }
    args.insert(args.end(), {"--from", std::to_string(from), "--to", std::to_string(to)});
    if (input.at("mode") == "fault") args.push_back("--observe");
    check(std::count_if(children.begin(), children.end(), [](auto& job){return job.pid > 0;}) < 8);
    if (children.size() == 32)
        children.erase(std::find_if(children.begin(), children.end(), [](auto& job){return job.pid < 0;}));
    auto& child = children.emplace_back();
    try {
        child.state = input;
        child.state["task_id"] = random_id();
        child.state["state"] = "starting";
        child.state["record"] = 0;
        child.state["throttled"] = false;
        if (input.at("mode") == "fault") child.state["moments"] = json::array{};
        child.launch(std::move(args));
    } catch (...) {
        children.pop_back();
        throw;
    }
    return child.state;
}

json::object Jobs::control(const json::object& input) {
    auto action = field(input, "action");
    auto id = field(input, "task_id");
    for (auto& child : children) {
        auto& state = child.state;
        if (state.at("task_id").as_string() != id) continue;
        check(child.pid > 0 && (state.at("state") == "starting" ||
            state.at("state") == "paused" || state.at("state") == "running"));
        if (action == "stop" && input.size() == 2) {
            child.stop("user");
            return state;
        }
        check(!state.at("throttled").as_bool() && state.at("mode") == "replay");
        if (action == "seek" && input.size() == 3) {
            auto time = input.at("value").as_int64();
            check(time >= state.at("from").as_int64() && time <= state.at("to").as_int64());
            if (auto found = sample_times.find(field(state, "dataset")); found != sample_times.end())
                check(std::binary_search(found->second.begin(), found->second.end(), time));
            action += " " + std::to_string(time);
        } else if (action == "speed" && input.size() == 3) {
            auto speed = field(input, "value");
            check(speed == "full" || (speed.find_first_not_of("0123456789.") == speed.npos &&
                                     speed.size() <= 16 && units(speed, "0.001") > 0));
            action += " " + speed;
        } else check((action == "pause" || action == "resume" || action == "step") && input.size() == 2);
        action += "\n";
        check(write(child.channel, action.data(), action.size()) == ssize_t(action.size()));
        return state;
    }
    throw std::invalid_argument("unknown task");
}
} // namespace tick
