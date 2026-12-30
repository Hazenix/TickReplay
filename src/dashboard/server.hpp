#pragma once

#include <string>
#include <memory>
#include <vector>

namespace tick {
struct Lane;

class Dashboard {
    struct Server;
    std::unique_ptr<Server> server;
public:
    Dashboard(unsigned short port, const std::vector<Lane*>& lanes, const std::string& binary, const std::string& registry);
    ~Dashboard();
};

} // namespace tick
