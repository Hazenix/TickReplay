#pragma once
#include <filesystem>
#include <boost/json.hpp>

namespace tick {

void log_event(boost::json::object event);
#ifdef __linux__
void limit_offline(std::string_view parent);
#endif
void preflight(const std::filesystem::path& root);

class CaptureLock {
    int fd;
public:
    explicit CaptureLock(const std::filesystem::path& root);
    CaptureLock(const CaptureLock&) = delete;
    CaptureLock& operator=(const CaptureLock&) = delete;
    ~CaptureLock();
};

} // namespace tick
