#include "replay/fault.hpp"
#include "recording/recording.hpp"
#include <iostream>
#include <optional>
#include <random>
#include <thread>

namespace tick {
namespace {
namespace json = boost::json;

Number time_of(const json::value& position) {
    return position.at("virtual_ms").as_int64();
}

bool same_gap(const Book& normal, const Book& receiver) {
    if (normal.gap_count != receiver.gap_count) return false;
    if (!normal.gap_count) return true;
    // 重复投递会改变本地记录号。对照缺口只比较市场位置，避免误报原录制已有的缺口。
    return normal.gaps.back().first == receiver.gaps.back().first &&
           normal.gaps.back().last == receiver.gaps.back().last;
}

json::value elapsed(const json::value& first, const json::value& last) {
    if (first.is_null() || last.is_null()) return nullptr;
    return time_of(last) - time_of(first);
}

bool disconnects(std::string_view action) {
    return action == "disconnect" || action == "late-snapshot" || action == "rate-limit" || action == "timeout";
}

struct Experiment {
    const FaultPlan& plan;
    const FaultVisitor& emit;
    Book normal, receiver;
    json::object original, observed;
    Number delivery = 0, first_gap = 0, due = 0;
    std::optional<Message> pending, old_snapshot;
    Header header;
    json::value difference, invalidated, resync, snapshot, recovered;
    Number clock_ms = 0;
    std::string observation = "unknown";
    Number fault_connection = 0, fault_round = 0, new_round = 0;

    json::array compare(const Message& source, Number now, bool delivered) {
        json::array milestones;
        clock_ms = now;
        bool aligned = normal.valid == receiver.valid && normal.last == receiver.last &&
            normal.top_bids() == receiver.top_bids() && normal.top_asks() == receiver.top_asks();
        auto mark = [&](std::string_view phase) {
            milestones.emplace_back(phase);
            return json::object{{"record", source.record}, {"virtual_ms", now},
                                {"delivery", delivered ? json::value(delivery) : nullptr},
                                {"normal_L", normal.last}, {"fault_L", receiver.last}};
        };
        bool gap_mismatch = !same_gap(normal, receiver);
        if (difference.is_null() && (!aligned || gap_mismatch)) difference = mark("first_difference");
        if (!delivered) return milestones;
        const auto& disposition = observed.at("disposition");
        if (!first_gap && disposition == "gap" && gap_mismatch) first_gap = source.record;
        if (invalidated.is_null() && !receiver.valid && (normal.valid || gap_mismatch) &&
            (disposition == "gap" || disposition == "disconnect" || disposition == "invalid")) {
            invalidated = mark("invalidated");
            observation = disposition.as_string();
            fault_connection = source.connection;
            fault_round = source.round;
            new_round = receiver.sync_round;
        }
        if (invalidated.is_null() || !recovered.is_null()) return milestones;
        if (resync.is_null() && disposition == "waiting_snapshot") resync = mark("resync");
        if (observed.at("type") == "snapshot" &&
            (disposition == "applied" || disposition == "waiting_bridge")) snapshot = mark("snapshot");
        if (aligned && receiver.valid) recovered = mark("recovered");
        return milestones;
    }

    void simulated_snapshot(Message msg) {
        // 使用当前已解码的连续覆盖区间，经过与真实快照相同的缓存衔接与追平判断。
        msg.type = "snapshot";
        msg.round = receiver.sync_round;
        Batch batch;
        batch.snapshot = true;
        batch.first = batch.last = normal.last;
        for (const auto& level : normal.bids) {
            if (!normal.bid_floor || level.first < normal.bid_floor) break;
            batch.bids.push_back(level);
        }
        for (const auto& level : normal.asks) {
            if (level.first > normal.ask_ceiling) break;
            batch.asks.push_back(level);
        }
        auto disposition = receiver.apply(std::move(batch), msg.record, msg.receive_ms);
        observed = book_view(receiver, header.instrument, msg, batch, disposition);
    }

    void deliver(const Message& source, Number now, std::string_view action, bool normal_advanced = true) {
        bool delivered = action != "drop" && action != "queued" && action != "waiting";
        if (delivered) {
            // 接收端只看见连续投递号和实际交付时间，无法读取源记录号或计划。
            auto msg = source;
            msg.record = ++delivery;
            msg.receive_ms = now;
            if (action == "pass" && header.restores(source.record) &&
                (source.record <= plan.record || plan.record < header.gap_first)) {
                // 跨历史断档后两路共用独立起点。重复投递的第二次仍须经过接收端。
                receiver = header.recovery->book;
                observed = header.recovery->view;
                observed["record"] = msg.record;
            } else if (action == "simulated_snapshot") {
                simulated_snapshot(std::move(msg));
            } else {
                if (disconnects(action)) {
                    msg.type = "disconnect";
                    msg.raw = std::string(action);
                } else if (!invalidated.is_null() && action == "pass" && msg.type == "delta"
                           && msg.connection == fault_connection && msg.round == fault_round) {
                    msg.round = new_round;
                }
                observed = process(receiver, header.instrument, msg);
            }
        }
        if (now < plan.from) return;
        if (header.anchor && source.record == header.gap_last + 1) {
            for (auto* view : {&original, &observed}) {
                (*view)["recording_gap_reason"] = header.gap_reason;
                (*view)["recording_gap_first"] = header.gap_first;
                (*view)["recording_gap_last"] = header.gap_last;
            }
        }
        auto milestones = compare(source, now, delivered);
        if (action != "pass" && action != "waiting") milestones.emplace_back(action);
        emit({{"kind", "event"}, {"mode", "fault"}, {"symbol", plan.symbol},
              {"batch", header.batch}, {"source", header.source}, {"action", action},
              {"source_record", source.record}, {"source_receive_ms", source.receive_ms},
              {"delivery", delivered ? json::value(delivery) : nullptr}, {"virtual_ms", now},
              {"snapshot_origin", action == "simulated_snapshot" ? "normal" : source.type == "snapshot" ? "recorded" : ""},
              {"milestones", std::move(milestones)}, {"normal_advanced", normal_advanced}, {"normal", original}, {"fault", observed}});
    }

    void release(Number now) {
        deliver(*pending, now, plan.action, false);
        pending.reset();
    }

    void accept(const Header& metadata, const Message& msg) {
        header = metadata;
        if (header.anchor && msg.record == header.gap_last + 1) {
            if (pending) throw std::invalid_argument("cannot carry delayed delivery across recording outage");
            normal = receiver = *header.anchor;
            old_snapshot.reset();
        }
        if (pending && plan.action == "delay" && due <= msg.receive_ms) release(due);
        // 独立检查点只给出处理后的状态，无法还原丢失或延迟这条消息之前的盘口。
        if (msg.record == plan.record && header.gap_reason == "confirmation_timeout" &&
            !normal.version && !(header.restores(msg.record) && plan.action == "duplicate"))
            throw std::invalid_argument("missing pre-fault context after recording gap");
        if (header.restores(msg.record)) {
            normal = header.recovery->book;
            original = header.recovery->view;
            if (original.at("receive_ms") != msg.receive_ms)
                throw std::runtime_error("checkpoint time mismatch");
        } else original = process(normal, header.instrument, msg);
        if (msg.record != plan.record) {
            if (plan.action == "late-snapshot" && msg.record < plan.record && msg.type == "snapshot")
                old_snapshot = msg;
            if (!invalidated.is_null() &&
                (msg.receive_ms - time_of(invalidated) < plan.retry_ms ||
                 (plan.action == "timeout" && (msg.type == "snapshot" ||
                    msg.receive_ms - time_of(invalidated) >= plan.timeout_ms)))) {
                deliver(msg, msg.receive_ms, "waiting");
                return;
            }
            deliver(msg, msg.receive_ms, "pass");
            if (old_snapshot && !resync.is_null()) {
                deliver(*old_snapshot, msg.receive_ms, "late_snapshot", false);
                old_snapshot.reset();
            }
            if (pending && plan.action == "reorder") release(msg.receive_ms);
            if (plan.recovery == "simulated" && normal.valid && !receiver.valid && !resync.is_null()
                && snapshot.is_null() && recovered.is_null() && msg.type == "delta")
                deliver(msg, msg.receive_ms, "simulated_snapshot", false);
        } else if (plan.action == "duplicate") {
            deliver(msg, msg.receive_ms, "pass");
            deliver(msg, msg.receive_ms, "duplicate", false);
        } else if (plan.action == "drop" || disconnects(plan.action)) {
            if (plan.action == "late-snapshot" && !old_snapshot)
                throw std::invalid_argument("late-snapshot requires a past snapshot");
            deliver(msg, msg.receive_ms, plan.action);
        } else {
            pending = msg;
            due = msg.receive_ms + plan.delay_ms;
            deliver(msg, msg.receive_ms, "queued");
        }
    }

    void finish() {
        if (pending && due <= plan.to) release(due);
        json::value duration, wait;
        auto resubscribe = elapsed(invalidated, resync);
        std::string status = "not_needed";
        if (!invalidated.is_null()) {
            duration = (recovered.is_null() ? clock_ms : time_of(recovered)) - time_of(invalidated);
            status = !recovered.is_null() ? "recovered" : snapshot.is_null() ? "no_snapshot" : "no_bridge";
            if (plan.action == "rate-limit" && duration.as_int64() < plan.retry_ms) status = "rate_limited";
            if (plan.action == "timeout" && plan.to - time_of(invalidated) >= plan.timeout_ms) {
                duration = plan.timeout_ms;
                status = "timeout";
            }
            wait = std::min(plan.retry_ms, duration.as_int64());
            if (!resubscribe.is_null()) resubscribe = resubscribe.as_int64() - wait.as_int64();
        }
        emit({{"kind", "summary"}, {"mode", "fault"}, {"symbol", plan.symbol},
              {"first_difference", difference}, {"invalidated", invalidated}, {"resync", resync},
              {"snapshot", snapshot}, {"recovered", recovered}, {"normal_gap_count", normal.gap_count},
              {"timing_ms", json::object{{"wait", wait},
                                          {"resubscribe", resubscribe},
                                          {"snapshot", elapsed(resync, snapshot)},
                                          {"catch_up", elapsed(snapshot, recovered)}}},
              {"recovery", status}, {"duration_ms", duration}, {"clock", "virtual"},
              {"action", plan.action}, {"record", plan.record}, {"deliveries", delivery},
              {"delay_ms", plan.delay_ms}, {"seed", plan.seed}, {"undelivered", pending.has_value()},
              {"injected_loss", plan.action == "drop" ? json::value(plan.record) : nullptr},
              {"receiver_gap_record", first_gap ? json::value(first_gap) : nullptr},
              {"receiver_observation", observation}});
    }
};

} // namespace

bool is_fault_action(std::string_view action) {
    return disconnects(action) || action == "drop" || action == "duplicate" ||
           action == "reorder" || action == "delay";
}

FaultDurationOption fault_duration_option(std::string_view action) {
    if (action == "delay") return {"delay_ms", "--delay-ms", &FaultPlan::delay_ms, 0};
    if (action == "rate-limit") return {"retry_ms", "--retry-ms", &FaultPlan::retry_ms, 1000};
    if (action == "timeout") return {"timeout_ms", "--timeout-ms", &FaultPlan::timeout_ms, 1000};
    return {};
}

void require_one_symbol(std::string_view symbol) {
    if (symbol.empty() || symbol.find_first_not_of("ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789") != symbol.npos)
        throw std::invalid_argument("expected one instrument");
}

FaultPlan fault_plan(int argc, char** argv) {
    if (argc < 6) throw std::invalid_argument(
        "usage: fault DIR SYMBOL ACTION RECORD [--from MS] [--to MS] [--seed N] "
        "[--recovery recorded|simulated] [--delay-ms N|--retry-ms N|--timeout-ms N]");
    FaultPlan plan{argv[2], argv[3], argv[4]};
    plan.record = units(argv[5], "1");
    auto option = fault_duration_option(plan.action);
    if (option.target) plan.*option.target = option.default_ms;
    for (int i = 6; i < argc; ++i) {
        std::string_view key = argv[i];
        if (++i >= argc) throw std::invalid_argument("missing fault option value");
        if (key == "--from") plan.from = units(argv[i], "1");
        else if (key == "--to") plan.to = units(argv[i], "1");
        else if (key == "--recovery") plan.recovery = argv[i];
        else if (key == "--seed") plan.seed = units(argv[i], "1");
        else if (option.target && key == option.flag) {
            plan.*option.target = units(argv[i], "1");
            if (plan.action == "delay" && !plan.delay_ms) throw std::invalid_argument("expected positive delay");
        } else throw std::invalid_argument("invalid fault option");
    }
    if (plan.action == "delay" && !plan.delay_ms)
        plan.delay_ms = 1 + std::mt19937_64(plan.seed)() % 1000;
    return plan;
}

void run_fault(const FaultPlan& plan, const FaultVisitor& emit) {
    if (plan.recovery != "recorded" && plan.recovery != "simulated")
        throw std::invalid_argument("expected recorded or simulated recovery");
    if (plan.action == "timeout" && (plan.recovery == "simulated" || !plan.timeout_ms))
        throw std::invalid_argument("timeout requires a positive duration and no simulated snapshot");
    if (plan.action == "rate-limit" && !plan.retry_ms) throw std::invalid_argument("expected positive retry duration");
    if (!is_fault_action(plan.action)) throw std::invalid_argument("unknown fault action");
    require_one_symbol(plan.symbol);
    bool found = false, successor = false;
    Number end = 0, connection = 0, round = 0;
    // 固定本次任务的封存边界，随后开放的新段不进入本次实验。
    read_recording(plan.dir, [&](const Header& header, const Message& msg) {
        if (header.instrument.symbol != plan.symbol)
            throw std::invalid_argument("fault requires one matching instrument");
        if (msg.receive_ms > plan.to) return;
        end = msg.record;
        if (msg.record == plan.record && msg.type == "delta" && msg.receive_ms >= plan.from) {
            Book validation;
            if (process(validation, header.instrument, msg).at("disposition") == "invalid")
                throw std::invalid_argument("invalid target delta");
            connection = msg.connection;
            round = msg.round;
            if (msg.receive_ms > std::numeric_limits<Number>::max() - plan.delay_ms)
                throw std::invalid_argument("virtual time overflow");
            found = true;
        } else if (found && msg.record - 1 == plan.record && msg.type == "delta"
                   && msg.connection == connection && msg.round == round) {
            successor = true;
        }
    });
    if (!found) throw std::invalid_argument("target must be a sealed delta within range");
    if (plan.action == "reorder" && !successor)
        throw std::invalid_argument("reorder requires an adjacent delta in the same round");
    Experiment experiment{plan, emit};
    read_recording(plan.dir, [&](const Header& header, const Message& msg) {
        if (msg.record <= end && msg.receive_ms <= plan.to) experiment.accept(header, msg);
    });
    experiment.finish();
}

int fault_command(int argc, char** argv) {
    bool observe = argc > 6 && std::string_view(argv[argc - 1]) == "--observe";
    auto plan = fault_plan(argc - int(observe), argv);
    run_fault(plan, [frames = observe ? 5 : 0](const json::object& view) mutable {
        std::cout << json::serialize(view) << '\n';
        // 看板只在关键帧短暂停留。暂停使用现实时间，不改变故障计划或虚拟时钟。
        if (frames && view.at("kind") == "event" && !view.at("milestones").as_array().empty()) {
            --frames;
            std::cout.flush();
            std::this_thread::sleep_for(std::chrono::milliseconds(350));
        }
    });
    return 0;
}

} // namespace tick
