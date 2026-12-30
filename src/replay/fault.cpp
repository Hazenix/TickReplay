#include "replay/fault.hpp"
#include "recording/recording.hpp"
#include <iostream>
#include <optional>
#include <random>

namespace tick {
namespace {
namespace json = boost::json;

struct Experiment {
    const FaultPlan& plan;
    const FaultVisitor& emit;
    Book normal, receiver;
    json::object original, observed;
    Number delivery = 0, first_gap = 0, due = 0;
    std::optional<Message> pending;
    Header header;

    void deliver(const Message& source, Number now, std::string_view action, bool normal_advanced = true) {
        bool delivered = action != "drop" && action != "queued";
        if (delivered) {
            // 接收端只看见连续投递号和实际交付时间，无法读取源记录号或计划。
            auto msg = source;
            msg.record = ++delivery;
            msg.receive_ms = now;
            observed = process(receiver, header.instrument, msg);
            if (source.record >= plan.record && !first_gap && observed.at("disposition") == "gap")
                first_gap = source.record;
        }
        if (now < plan.from) return;
        emit({{"kind", "event"}, {"mode", "fault"}, {"symbol", plan.symbol},
              {"batch", header.batch}, {"source", header.source}, {"action", action},
              {"source_record", source.record}, {"source_receive_ms", source.receive_ms},
              {"delivery", delivered ? json::value(delivery) : nullptr}, {"virtual_ms", now},
              {"normal_advanced", normal_advanced}, {"normal", original}, {"fault", observed}});
    }

    void release(Number now) {
        deliver(*pending, now, plan.action, false);
        pending.reset();
    }

    void accept(const Header& metadata, const Message& msg) {
        header = metadata;
        if (pending && plan.action == "delay" && due <= msg.receive_ms) release(due);
        original = process(normal, header.instrument, msg);
        if (msg.record != plan.record) {
            deliver(msg, msg.receive_ms, "pass");
            if (pending && plan.action == "reorder") release(msg.receive_ms);
        } else if (plan.action == "duplicate") {
            deliver(msg, msg.receive_ms, "pass");
            deliver(msg, msg.receive_ms, "duplicate", false);
        } else if (plan.action == "drop") {
            deliver(msg, msg.receive_ms, "drop");
        } else {
            pending = msg;
            due = msg.receive_ms + plan.delay_ms;
            deliver(msg, msg.receive_ms, "queued");
        }
    }

    void finish() {
        if (pending && due <= plan.to) release(due);
        emit({{"kind", "summary"}, {"mode", "fault"}, {"symbol", plan.symbol},
              {"action", plan.action}, {"record", plan.record}, {"deliveries", delivery},
              {"delay_ms", plan.delay_ms}, {"seed", plan.seed}, {"undelivered", pending.has_value()},
              {"injected_loss", plan.action == "drop" ? json::value(plan.record) : nullptr},
              {"receiver_gap_record", first_gap ? json::value(first_gap) : nullptr},
              {"receiver_observation", first_gap ? "gap" : "unknown"}});
    }
};

} // namespace

FaultPlan fault_plan(int argc, char** argv) {
    if (argc < 6) throw std::invalid_argument("usage: fault DIR SYMBOL ACTION RECORD [--from MS] [--to MS]");
    FaultPlan plan{argv[2], argv[3], argv[4]};
    plan.record = units(argv[5], "1");
    for (int i = 6; i < argc; ++i) {
        std::string_view key = argv[i];
        if (++i >= argc) throw std::invalid_argument("missing fault option value");
        if (key == "--from") plan.from = units(argv[i], "1");
        else if (key == "--to") plan.to = units(argv[i], "1");
        else if (key == "--seed") plan.seed = units(argv[i], "1");
        else if (key == "--delay-ms" && plan.action == "delay") {
            plan.delay_ms = units(argv[i], "1");
            if (!plan.delay_ms) throw std::invalid_argument("expected positive delay");
        } else throw std::invalid_argument("invalid fault option");
    }
    if (plan.action == "delay" && !plan.delay_ms)
        plan.delay_ms = 1 + std::mt19937_64(plan.seed)() % 1000;
    return plan;
}

void run_fault(const FaultPlan& plan, const FaultVisitor& emit) {
    if (plan.action != "drop" && plan.action != "duplicate" && plan.action != "delay"
        && plan.action != "reorder") throw std::invalid_argument("unknown fault action");
    if (plan.symbol.empty() || plan.symbol.find_first_not_of("ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789") != plan.symbol.npos)
        throw std::invalid_argument("expected one instrument");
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
    run_fault(fault_plan(argc, argv), [](const json::object& view) {
        std::cout << json::serialize(view) << '\n';
    });
    return 0;
}

} // namespace tick
