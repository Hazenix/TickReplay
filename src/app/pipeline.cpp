#include "app/pipeline.hpp"
#include "market/features.hpp"
#include <algorithm>
#include <iostream>
#include <thread>
#include <poll.h>
#include <unistd.h>

namespace tick {
namespace json = boost::json;
using namespace std::chrono;

Lane::Lane(std::filesystem::path root, Header metadata, LaneLimits limits)
    : header(std::move(metadata)), dir(root / header.batch / header.instrument.symbol), limits(limits),
      market(limits.market_capacity), disk(limits.disk_capacity) {}

Number Lane::elapsed_us() const {
    return duration_cast<microseconds>(Clock::now() - started).count();
}

void Lane::interrupt(std::string cause) {
    {
        std::lock_guard lock(publication);
        if (!disk_error.empty()) return;
        disk_error = cause;
    }
    std::cerr << header.instrument.symbol << " recording interrupted: " << cause << std::endl;
}

void Lane::revoke(const Message& message, std::string cause) {
    std::lock_guard lock(publication);
    revoked = message.record;
    revoked_round = std::max(revoked_round, std::pair{message.connection, message.round});
    reason = std::move(cause);
}

bool Lane::enqueue(const SharedMessage& message) {
    received = message->record;
    if (message->type == "disconnect") revoke(*message, message->raw);
    if (!disk.push(message)) {
        ++disk_drops;
        interrupt("disk_queue_full");
    }
    disk_peak = std::max({size_t{1}, disk_peak.load(), disk.size()});
    if (!market.push(message)) {
        revoke(*message, "market_queue_full");
        ++market_drops;
        interrupt("unconfirmed_market");
        return false;
    }
    market_peak = std::max({size_t{1}, market_peak.load(), market.size()});
    return true;
}

json::object Lane::view() {
    std::shared_ptr<const json::object> saved;
    std::string invalid_reason, recording_error;
    {
        std::lock_guard lock(publication);
        saved = latest;
        if (saved && saved->at("valid").as_bool()) {
            auto generation = std::pair{saved->at("active_connection").as_int64(), saved->at("sync_round").as_int64()};
            if (saved->at("record").as_int64() <= revoked || generation <= revoked_round)
                invalid_reason = reason;
        }
        recording_error = disk_error;
    }
    json::object out = saved ? *saved : json::object{{"symbol", header.instrument.symbol},
        {"batch", header.batch}, {"source", header.source}, {"valid", false}, {"reason", "starting"}};
    // 断线或队列已满时立即撤销旧视图，不能等行情线程出队。
    if (!invalid_reason.empty()) {
        out["valid"] = false;
        out["reason"] = invalid_reason;
        out["bids"] = json::array{};
        out["asks"] = json::array{};
        add_features(out, nullptr);
    }
    out["market_queue"] = market.size();
    out["disk_queue"] = disk.size();
    out["market_peak"] = market_peak.load();
    out["disk_peak"] = disk_peak.load();
    out["market_drops"] = market_drops.load();
    out["recording_missing"] = disk_drops.load();
    out["recording"] = recording_error.empty() ? "recording" : "interrupted";
    out["recording_error"] = recording_error;
    out["verified"] = verified.load();
    out["received"] = received.load();
    return out;
}

bool Lane::process_batch(bool draining) {
    if (!ready || (!draining && elapsed_us() < next_market)) return false;
    bool worked = false;
    for (int count = 0; count < 16; ++count) {
        auto message = market.pop();
        if (!message) break;
        worked = true;
        auto before = elapsed_us();
        bool was_valid = book.valid;
        auto previous_round = book.sync_round;
        auto current = recorded_view(book, header, *message);
        auto committed = elapsed_us();
        current.erase("raw");
        auto checkpoint = checkpoints.capture(book, current);
        if (!results.push(std::make_shared<const Message>(Message{message->record, 0, 0, 0,
                                                                   "confirm", std::move(checkpoint)})))
            interrupt("result_queue_full");

        bool need = current.at("disposition") == "waiting_snapshot" || current.at("disposition") == "old_snapshot";
        if ((need && !waiting) || current.at("disposition") == "old_snapshot" ||
            book.valid != was_valid || previous_round != book.sync_round)
            sync(book.connection, book.sync_round, book.valid, need);
        waiting = need;
        if (message->type == "disconnect" && invalid < 0) invalid = message->mono_ms;
        if (message->type == "connect") {
            subscribed = message->mono_ms;
            attempt = std::min(attempted.load(), subscribed);
        }
        if (message->type == "snapshot" && current.at("disposition") != "stale")
            snapshot = message->mono_ms;
        if (book.valid && invalid >= 0) {
            current["recovery"] = json::object{{"invalid_ms", invalid}, {"wait_ms", attempt - invalid},
                {"subscribe_ms", subscribed - attempt}, {"snapshot_ms", snapshot - subscribed},
                {"catch_up_ms", message->mono_ms - snapshot}, {"total_ms", message->mono_ms - invalid}};
            invalid = -1;
        }
        if (book.valid && current.at("disposition") == "applied") last_valid_ms = message->receive_ms;
        current["last_valid_ms"] = last_valid_ms;
        current["reconnects"] = book.connection - 1;
        current["queue_us"] = before - message->ingress_us;
        current["processing_us"] = committed - message->ingress_us;
        processing_times.push_back(committed - message->ingress_us);
        if (processing_times.size() > 1024) processing_times.pop_front();
        std::vector<Number> sorted(processing_times.begin(), processing_times.end());
        std::sort(sorted.begin(), sorted.end());
        current["processing_p50_us"] = sorted[(sorted.size() - 1) / 2];
        current["processing_p99_us"] = sorted[(sorted.size() * 99 - 1) / 100];
        auto published = std::make_shared<const json::object>(std::move(current));
        {
            std::lock_guard lock(publication);
            latest = std::move(published);
        }
        terminal.push(std::make_shared<const Message>(Message{
            message->record, 0, 0, 0, "view", json::serialize(view()) + "\n"}));
        if (!draining && limits.market_delay_ms) {
            next_market = before + limits.market_delay_ms * 1000;
            break;
        }
    }
    return worked;
}

bool Lane::write_batch(bool draining) {
    if (!ready || (!draining && elapsed_us() < next_disk)) return false;
    bool worked = false;
    try {
        for (int count = 0; count < 16; ++count) {
            auto message = disk.pop();
            auto confirmation = results.pop();
            if (!message && !confirmation) break;
            worked = true;
            if (failed) {
                if (message) ++disk_drops;
                continue;
            }
            if (!recorder) recorder.emplace(dir, header.instrument, header.batch, header.source);
            if (message) recorder->append(*message);
            if (confirmation) recorder->confirm(confirmation->record, confirmation->raw);
            if (!draining && limits.disk_delay_ms) {
                next_disk = elapsed_us() + limits.disk_delay_ms * 1000;
                break;
            }
        }
        if (recorder && !failed) {
            recorder->poll(elapsed_us() / 1000);
            verified = recorder->verified();
        }
    } catch (const std::exception& error) {
        failed = true;
        interrupt(error.what());
    }
    return worked;
}

void Lane::finish() {
    if (!recorder || failed) return;
    try {
        recorder->finish();
        verified = recorder->verified();
    } catch (const std::exception& error) {
        interrupt(error.what());
    }
}

// 标准输出可能是没有消费者的管道，阻塞时仅保留各标的最新画面。
static void display(const std::vector<Lane*>& lanes, std::atomic<bool>& done) {
    pollfd output{STDOUT_FILENO, POLLOUT, 0};
    for (;;) {
        bool draining = done.load();
        bool worked = false;
        for (auto* lane : lanes) {
            auto line = lane->terminal.pop();
            if (!line) continue;
            worked = true;
            std::string_view remaining(line->raw);
            while (!remaining.empty()) {
                int status = ::poll(&output, 1, 20);
                if (status < 0 && errno == EINTR) continue;
                if (status < 0 || (status && !(output.revents & POLLOUT))) return;
                if (!status) {
                    if (done.load()) return;
                    if (remaining.size() == line->raw.size())
                        while (auto newer = lane->terminal.pop()) {
                            line = std::move(newer);
                            remaining = line->raw;
                        }
                    continue;
                }
                auto count = ::write(STDOUT_FILENO, remaining.data(), std::min<size_t>(512, remaining.size()));
                if (count < 0 && errno == EINTR) continue;
                if (count <= 0) return;
                remaining.remove_prefix(count);
            }
        }
        if (!worked && draining) return;
        if (!worked) std::this_thread::sleep_for(1ms);
    }
}

void run_workers(const std::vector<Lane*>& lanes, const std::function<void()>& receive) {
    std::atomic<bool> network_done{false}, market_done{false};
    auto rotate = [&](auto consume, std::atomic<bool>& done) {
        for (;;) {
            bool draining = done.load();
            bool worked = false;
            for (auto* lane : lanes) worked |= (lane->*consume)(draining);
            if (!worked && draining) break;
            if (!worked) std::this_thread::sleep_for(500us);
        }
    };
    std::thread terminal([&] { display(lanes, market_done); });
    std::thread market([&] {
        rotate(&Lane::process_batch, network_done);
        market_done = true;
    });
    std::thread disk([&] {
        rotate(&Lane::write_batch, market_done);
        for (auto* lane : lanes) lane->finish();
    });
    std::exception_ptr error;
    try {
        receive();
    } catch (...) {
        error = std::current_exception();
    }
    network_done = true;
    market.join();
    disk.join();
    terminal.join();
    if (error) std::rethrow_exception(error);
}

} // namespace tick
