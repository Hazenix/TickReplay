#pragma once

#include "feed/decoder.hpp"
#include <filesystem>
#include <functional>
#include <limits>

namespace tick {

struct FaultPlan {
    std::filesystem::path dir;
    std::string symbol, action;
    std::string recovery = "recorded";
    Number seed = 0, delay_ms = 0, retry_ms = 0, timeout_ms = 0;
    Number record = 0, from = 0, to = std::numeric_limits<Number>::max();
};

struct FaultDurationOption {
    const char* field;
    const char* flag;
    Number FaultPlan::*target;
    Number default_ms;
};

using FaultVisitor = std::function<void(const boost::json::object&)>;
bool is_fault_action(std::string_view action);
FaultDurationOption fault_duration_option(std::string_view action);
void require_one_symbol(std::string_view symbol);
FaultPlan fault_plan(int argc, char** argv);
void run_fault(const FaultPlan& plan, const FaultVisitor& emit);
int fault_command(int argc, char** argv);

} // namespace tick
