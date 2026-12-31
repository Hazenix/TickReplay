#include "app/pipeline.hpp"
#include "app/service.hpp"
#include "market/features.hpp"
#include <algorithm>
#include <condition_variable>
#include <cstdlib>
#include <thread>
#include <utility>
#include <poll.h>
#include <unistd.h>

namespace tick {
namespace json = boost::json;
using namespace std::chrono;

Lane::Lane(std::filesystem::path root, Header metadata, LaneLimits limits)
    : header(std::move(metadata)), dir(root / header.batch / header.instrument.symbol), limits(limits),
      market(limits.market_capacity), disk(limits.disk_capacity) {
    if (!limits.measure.empty()) samples.resize(32768);
}

Number Lane::elapsed_us() const {
    return duration_cast<microseconds>(Clock::now() - started).count();
}

void Lane::event(std::string_view name, Number record, json::object extra) const {
    extra["event"] = name;
    extra["batch"] = header.batch;
    extra["symbol"] = header.instrument.symbol;
    extra["record"] = record;
    extra["verified"] = verified.load();
    log_event(std::move(extra));
}

void Lane::interrupt(std::string cause, Number record, Number receive_ms) {
    {
        std::lock_guard lock(publication);
        if (!disk_error.empty()) return;
        disk_error = cause;
        interrupted_at = record;
        lost_since_ms = receive_ms;
        first_lost = record;
    }
    event("recording interrupted", record, {{"reason", cause}});
}

void Lane::revoke(const Message& message, std::string cause) {
    std::lock_guard lock(publication);
    if (cause == "market_queue_full" && !first_drop)
        first_drop.emplace(message.record, message.mono_ms);
    revoked = message.record;
    revoked_round = std::max(revoked_round, std::pair{message.connection, message.round});
    reason = std::move(cause);
}

bool Lane::enqueue(const SharedMessage& message) {
    {
        std::lock_guard lock(publication);
        received = message->record;
        receive_times.push_back(message->mono_ms);
        if (receive_times.size() > 8192) receive_times.pop_front();
    }
    if (message->type == "connect") connected = true;
    if (message->type == "disconnect") connected = false;
    if (message->type == "disconnect") revoke(*message, message->raw);
    if (limits.measure != "memory") {
        if (!disk.push(message)) interrupt("disk_queue_full", message->record, message->receive_ms);
        disk_peak = std::max({size_t{1}, disk_peak.load(), disk.size()});
    }
    if (!market.push(message)) {
        revoke(*message, "market_queue_full");
        if (++market_drops == 1) event("market_queue_full", message->record);
        interrupt("unconfirmed_market", message->record, message->receive_ms);
        return false;
    }
    market_peak = std::max({size_t{1}, market_peak.load(), market.size()});
    return true;
}

json::object Lane::view(bool dashboard) {
    std::shared_ptr<const json::object> saved;
    std::string invalid_reason, recording_error;
    Number gap_first, gap_last, missing, position, confirmed;
    json::value persist_lag;
    bool online;
    {
        std::lock_guard lock(publication);
        saved = latest;
        online = connected.load();
        position = received;
        confirmed = verified;
        if (confirmed > 0 && confirmed <= position && size_t(position - confirmed) < receive_times.size())
            persist_lag = receive_times.back() - receive_times[receive_times.size() - 1 - (position - confirmed)];
        if (saved && saved->at("valid").as_bool()) {
            auto generation = std::pair{saved->at("active_connection").as_int64(), saved->at("sync_round").as_int64()};
            if (saved->at("record").as_int64() <= revoked || generation <= revoked_round)
                invalid_reason = reason;
            else if (!online) invalid_reason = "disconnected";
            else if (dashboard && !samples.empty()) {
                auto record = saved->at("record").as_int64();
                if (size_t(record) < samples.size() && !samples[record].dashboard)
                    samples[record].dashboard = elapsed_us();
            }
        }
        recording_error = disk_error;
        gap_first = first_lost;
        gap_last = disk_error.empty() ? last_lost : received.load();
        missing = disk_drops.load() + (disk_error.empty() ? 0 : std::max<Number>(0, gap_last - gap_first + 1));
    }
    json::object out = saved ? *saved : json::object{{"symbol", header.instrument.symbol},
        {"batch", header.batch}, {"source", header.source}, {"valid", false}, {"reason", position && !ready ? "metadata_pending" : "starting"}};
    // 终端与健康接口先撤销陈旧报价，即使行情线程还在处理断线前的记录。
    // 回放按原始输入顺序到达断线记录时才失效，不能将此处的覆盖状态写回历史。
    if (!invalid_reason.empty()) {
        out["valid"] = false;
        out["reason"] = invalid_reason;
        out["bids"] = json::array{};
        out["asks"] = json::array{};
        out["bid_coverage"] = "missing";
        out["ask_coverage"] = "missing";
        add_features(out, nullptr);
    }
    out["market_queue"] = market.size();
    out["disk_queue"] = disk.size();
    out["market_peak"] = market_peak.load();
    out["disk_peak"] = disk_peak.load();
    out["market_drops"] = market_drops.load();
    out["disk_free_bytes"] = disk_free_bytes.load();
    out["recording_missing"] = missing;
    if (gap_first) {
        out["recording_gap_first"] = gap_first;
        out["recording_gap_last"] = gap_last;
    }
    out["recording"] = limits.measure == "memory" ? "disabled" :
        recording_error.empty() ? "recording" : "interrupted";
    out["recording_error"] = recording_error;
    out["verified"] = confirmed;
    out["received"] = position;
    out["connected"] = online;
    out["persist_lag_ms"] = persist_lag;
    if (!saved) {
        out["feature_ready"] = false;
        out["last_recovery"] = nullptr;
        out["last_sync_ms"] = nullptr;
    }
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
        std::string anchor;
        if (need_anchor && book.valid && latest && message->type == "delta" &&
            latest->at("record").as_int64() == message->record - 1) {
            // 保留实时窗口，恢复点的历史窗口必须从可核实的输入重新预热。
            auto copy = book;
            auto view = *latest;
            copy.reset_window();
            add_features(view, &copy);
            anchor = CheckpointTimer::encode(copy, std::move(view));
        }
        auto current = recorded_view(book, header, *message);
        auto committed = elapsed_us();
        if (size_t(message->record) < samples.size() && message->type == "delta" &&
            current.at("disposition") == "applied") {
            auto& sample = samples[message->record];
            sample.ingress = message->ingress_us;
            sample.commit = committed;
        }
        current.erase("raw");
        bool restart = !anchor.empty() && current.at("disposition") == "applied";
        if (restart) resumed_event_ms = book.feature_event_ms;
        std::string checkpoint;
        if (restart) checkpoint = std::move(anchor);
        else if (limits.measure != "memory" && (resumed_event_ms < 0 || book.feature_event_ms - resumed_event_ms >= 60'000))
            checkpoint = checkpoints.capture(book, current);
        if (limits.measure != "memory" && !results.push(std::make_shared<const Message>(Message{message->record, message->receive_ms,
                0, 0, restart ? "resume" : "confirm", std::move(checkpoint)})))
            interrupt("result_queue_full", message->record, message->receive_ms);

        // 网络收到响应后，行情队列中可能仍有元数据、控制消息和待衔接增量。
        // 以连接和同步轮次去重，同一轮内仅确认快照过旧后才需要重取。
        auto generation = std::pair{book.connection, book.sync_round};
        bool initial = current.at("disposition") == "old_snapshot" ||
            (current.at("disposition") == "waiting_snapshot" && requested_snapshot != generation);
        if (initial) requested_snapshot = generation;
        // 补深仅由继续推进的增量触发。静默、重复包或快照响应本身都不能形成取快照循环。
        bool refresh = message->type == "delta" && current.at("disposition") == "applied" &&
            message->mono_ms >= next_depth_check &&
            (current.at("bid_coverage") != "full" || current.at("ask_coverage") != "full");
        if (refresh) next_depth_check = message->mono_ms + 100;
        if (refresh || initial || book.valid != was_valid || previous_round != book.sync_round)
            sync(book.connection, book.sync_round, book.valid, initial ? DepthRequest::initial :
                 refresh ? DepthRequest::refresh : DepthRequest::none);
        bool lost = message->type == "disconnect" || (was_valid && !book.valid);
        if (lost || initial) {
            auto time = lost ? message->mono_ms : -1;
            // 过载时第一条被丢弃的消息不会被消费，异常起点应取撤销时刻。
            {
                std::lock_guard lock(publication);
                if (first_drop && first_drop->first < message->record) {
                    time = first_drop->second;
                    first_drop.reset();
                }
            }
            if (time >= 0 && invalid < 0) invalid = attempt = subscribed = snapshot = time;
        }
        if (message->type == "connect") {
            subscribed = message->mono_ms;
            attempt = std::clamp(attempted.load(), invalid, subscribed);
        } else if (initial && invalid >= 0 && subscribed == invalid) {
            // 同连接失效无需重订阅，等到下一批可缓存增量再开始取快照。
            attempt = subscribed = message->mono_ms;
        }
        if (message->type == "snapshot" && current.at("disposition") != "stale")
            snapshot = message->mono_ms;
        if (book.valid && invalid >= 0) {
            current["recovery"] = json::object{{"invalid_ms", invalid}, {"wait_ms", attempt - invalid},
                {"subscribe_ms", subscribed - attempt}, {"snapshot_ms", snapshot - subscribed},
                {"catch_up_ms", message->mono_ms - snapshot}, {"total_ms", message->mono_ms - invalid}};
            last_recovery = current.at("recovery");
            invalid = -1;
        }
        if (!was_valid && book.valid)
            last_sync_ms = current.contains("recovery") ? last_recovery.at("total_ms") :
                json::value(message->mono_ms - subscribed);
        current["last_sync_ms"] = last_sync_ms;
        current["last_recovery"] = last_recovery;
        if (book.valid != was_valid) {
            json::object detail{{"L", book.last}, {"gap_count", book.gap_count}, {"reason", book.reason}};
            if (auto recovery = current.if_contains("recovery")) detail["recovery"] = *recovery;
            event(book.valid ? "book_ready" : "book_invalid", message->record, std::move(detail));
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

bool Lane::space_available(Number record) {
    auto now = elapsed_us();
    if (now >= next_probe) {
        auto path = dir;
        while (!path.empty() && !std::filesystem::exists(path)) path = path.parent_path();
        disk_free_bytes = std::filesystem::space(path.empty() ? "." : path).available;
        next_probe = now + 1'000'000;
    }
    if (limits.stop_at && record >= limits.stop_at && record < limits.resume_at) return false;
    return disk_free_bytes >= 128 * 1024 * 1024;
}

void Lane::resume(const Message& message, const Message& confirmation) {
    if (confirmation.type != "resume" || message.record <= first_lost) return;
    auto gap_first = first_lost;
    if (recorder) recorder->seal_prefix(lost_since_ms);
    recorder.emplace(dir, header, message, confirmation.raw, gap_first, lost_since_ms, disk_error);
    verified = recorder->verified();
    {
        std::lock_guard lock(publication);
        last_lost = message.record - 1;
        disk_drops += last_lost - first_lost + 1;
        interrupted_at = 0;
        disk_error.clear();
        need_anchor = false;
    }
    failed = false;
    event("recording resumed", message.record, {{"gap_first", gap_first}, {"gap_last", message.record - 1}});
}

void Lane::confirm_durable() {
    Number upto = recorder->verified();
    if (!samples.empty() && upto > verified) {
        auto now = elapsed_us();
        for (Number i = verified + 1; i <= upto && size_t(i) < samples.size(); ++i)
            samples[i].durable = now;
    }
    verified = upto;
}

void Lane::report_samples() const {
    if (samples.empty()) return;
    json::array observations;
    for (const auto& point : samples)
        if (point.commit) observations.emplace_back(json::array{point.ingress, point.commit, point.dashboard, point.durable});
    event("mock_measure", received, {{"samples", std::move(observations)},
        {"truncated", size_t(received.load()) >= samples.size()},
        {"market_peak", market_peak.load()}, {"disk_peak", disk_peak.load()},
        {"market_drops", market_drops.load()}, {"disk_drops", disk_drops.load()}});
}

bool Lane::write_batch(bool draining) {
    if (!draining && elapsed_us() < next_disk) return false;
    bool worked = false;
    Number position = received, time = duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
    try {
        for (int count = 0; count < 16; ++count) {
            if (!pending_raw) pending_raw = disk.pop();
            if (!pending_result) pending_result = results.pop();
            if (!pending_raw && !pending_result) break;
            const auto& input = pending_raw ? *pending_raw : *pending_result;
            position = input.record;
            time = input.receive_ms;
            bool available = space_available(position);
            if (!available && !failed)
                interrupt(limits.stop_at && position >= limits.stop_at && position < limits.resume_at
                           ? limits.failure : "low_space", position, time);
            auto boundary = interrupted_at.load();
            if (!failed && boundary && position >= boundary) {
                failed = true;
                // 在旧段结束处重读校验，未核实的尾巴不与新起点连接。
                if (recorder) {
                    recorder->finish();
                    verified = recorder->published();
                    recorder.reset();
                }
                std::lock_guard lock(publication);
                first_lost = verified + 1;
            }
            if (failed) {
                need_anchor = available;
                // 只在恢复时配对原始输入与确认，防止把独立起点接到另一条增量。
                if (available && (!pending_raw || !pending_result) && !draining) break;
                if (pending_raw && pending_result && pending_raw->record == pending_result->record) {
                    if (available) resume(*pending_raw, *pending_result);
                    pending_raw.reset();
                    pending_result.reset();
                } else if (!pending_result || (pending_raw && pending_raw->record < pending_result->record)) {
                    pending_raw.reset();
                } else {
                    pending_result.reset();
                }
            } else {
                if (!recorder) {
                    // 精度由网络线程在 ready 发布前写入。此前只读取不变的标的名。
                    auto instrument = ready ? header.instrument : Instrument{header.instrument.symbol, "", ""};
                    recorder.emplace(dir, std::move(instrument), header.batch, header.source);
                }
                if (recorder->awaiting_precision() && ready) recorder->set_precision(header.instrument);
                if (pending_raw) recorder->append(*pending_raw);
                if (pending_result) recorder->confirm(pending_result->record,
                    pending_result->type == "confirm" ? pending_result->raw : std::string{});
                pending_raw.reset();
                pending_result.reset();
            }
            worked = true;
            if (!failed && !draining && limits.disk_delay_ms) {
                next_disk = elapsed_us() + limits.disk_delay_ms * 1000;
                break;
            }
        }
        if (recorder && !failed) {
            recorder->poll(elapsed_us() / 1000);
            confirm_durable();
        }
    } catch (const std::exception& error) {
        // 已确认位置可能领先于封存位置。留住旧段，磁盘可写后先核查再接续。
        if (recorder) verified = recorder->verified();
        pending_raw.reset();
        pending_result.reset();
        failed = true;
        interrupt(error.what(), verified + 1, time);
        std::lock_guard lock(publication);
        first_lost = verified + 1;
    }
    return worked;
}

void Lane::finish() {
    if (!recorder) return;
    if (!failed) {
        try {
            recorder->finish();
            confirm_durable();
            return;
        } catch (const std::exception& error) {
            verified = recorder->verified();
            auto now = duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
            interrupt(error.what(), verified + 1, now);
        }
    }
    try {
        recorder->seal_prefix(lost_since_ms);
    } catch (const std::exception& error) {
        event("recording prefix unsealed", verified, {{"reason", error.what()}});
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
    // fsync 也可能长期阻塞。到期不补签确认，重启时只核查已有的连续前缀。
    std::mutex shutdown_mutex;
    std::condition_variable drained;
    bool complete = false;
    std::thread deadline([&] {
        std::unique_lock lock(shutdown_mutex);
        if (drained.wait_for(lock, 8s, [&] { return complete; })) return;
        for (auto* lane : lanes)
            lane->event("shutdown_timeout", lane->received, {{"unknown_from", lane->verified + 1}});
        flush_timeout_events();
        std::_Exit(124);
    });
    market.join();
    disk.join();
    terminal.join();
    {
        std::lock_guard lock(shutdown_mutex);
        complete = true;
    }
    drained.notify_one();
    deadline.join();
    if (error) std::rethrow_exception(error);
}

} // namespace tick
