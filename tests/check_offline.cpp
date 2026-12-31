// 只在父测试创建的临时目录中，以与采集进程相同的用户实测读写。
#include "app/service.hpp"
#include <cerrno>
#include <fcntl.h>
#include <iostream>
#include <unistd.h>

int main() {
    char name[] = "sample.XXXXXX";
    int fd = mkstemp(name);
    if (fd < 0 || write(fd, "x", 1) != 1 || close(fd)) return 1;
    tick::limit_offline(std::to_string(getppid()));
    char byte = 0;
    fd = open(name, O_RDONLY);
    if (fd < 0 || read(fd, &byte, 1) != 1 || byte != 'x' || close(fd)) return 1;
    auto denied = [](int result, const char* operation) {
        if (result != -1 || errno != EACCES) {
            std::cerr << operation << " expected EACCES, got " << result << '\n';
            return false;
        }
        return true;
    };
    return !(denied(open(name, O_WRONLY), "write") &&
             denied(truncate(name, 0), "truncate") &&
             denied(open("new.bin", O_CREAT | O_EXCL | O_WRONLY, 0600), "create") &&
             denied(rename(name, "other.bin"), "rename") && denied(unlink(name), "unlink"));
}
