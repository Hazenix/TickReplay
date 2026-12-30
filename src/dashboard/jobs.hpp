#pragma once

#include <boost/json.hpp>
#include <chrono>
#include <list>
#include <map>
#include <string>
#include <vector>
#include <sys/types.h>

namespace tick {

// 只有看板的单个 io_context 线程访问此表。路径、子进程和描述符不进入响应。
struct Jobs {
    Jobs(std::string binary, const std::string& registry);
    boost::json::object list() const;
    const boost::json::object* find(const std::string& id) const;
    boost::json::object create(const boost::json::object& input);
    boost::json::object control(const boost::json::object& input);
    void poll(size_t pressure);
    const std::string token;

private:
    struct Child {
        pid_t pid = -1;
        int channel = -1;
        std::string pending;
        boost::json::object state;
        std::chrono::steady_clock::time_point suspended;
        void throttle(bool pause, size_t pressure);
        ~Child();
        void launch(std::vector<std::string> args);
        void update(boost::json::object event);
        void read_output();
        void stop(std::string reason);
    };
    struct Delta {
        int64_t record, receive_ms;
        bool past_snapshot, adjacent;
    };
    std::map<std::string, std::vector<Delta>> deltas;
    void append_fault(const boost::json::object& request, std::vector<std::string>& args) const;
    std::string binary;
    boost::json::array datasets, rejected;
    std::map<std::string, std::vector<int64_t>> sample_times;
    std::map<std::string, std::vector<std::string>> arguments;
    std::list<Child> children;
    bool high = false, congested = false;
};

} // namespace tick
