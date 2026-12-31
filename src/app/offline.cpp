#ifdef __linux__
#include <csignal>
#include <fstream>
#include <linux/ioprio.h>
#include <sys/prctl.h>
#include <sys/resource.h>
#include <sys/syscall.h>
#include "app/service.hpp"
#include <algorithm>
#include <linux/landlock.h>
#include <unistd.h>

namespace tick {
void limit_offline(std::string_view parent) {
    // 只约束看板启动的离线子进程。父进程异常退出时也能终止被暂停的任务。
    if (prctl(PR_SET_PDEATHSIG, SIGKILL) < 0 || parent != std::to_string(getppid()))
        throw std::runtime_error("offline task lost its parent");
    if (setpriority(PRIO_PROCESS, 0, std::max(10, getpriority(PRIO_PROCESS, 0))) < 0 ||
        syscall(SYS_ioprio_set, IOPRIO_WHO_PROCESS, 0, IOPRIO_PRIO_VALUE(IOPRIO_CLASS_IDLE, 0)) < 0)
        throw std::system_error(errno, std::generic_category(), "offline scheduling limits");
    // 限制启动后额外映射的空间，保留装载器和内存检查器已映射的区域。
    rlimit limit{};
    rlim_t pages;
    if (!(std::ifstream("/proc/self/statm") >> pages) || getrlimit(RLIMIT_AS, &limit) < 0)
        throw std::runtime_error("cannot read offline address space");
    limit.rlim_cur = std::min(limit.rlim_cur, pages * sysconf(_SC_PAGESIZE) + (256UL << 20));
    if (setrlimit(RLIMIT_AS, &limit) < 0)
        throw std::system_error(errno, std::generic_category(), "offline memory limit");

    // 结果仅写入已连接的任务通道。空规则集拒绝新开的写句柄及目录变更。
    landlock_ruleset_attr rules{};
    rules.handled_access_fs = LANDLOCK_ACCESS_FS_WRITE_FILE | LANDLOCK_ACCESS_FS_TRUNCATE |
        LANDLOCK_ACCESS_FS_REMOVE_DIR | LANDLOCK_ACCESS_FS_REMOVE_FILE | LANDLOCK_ACCESS_FS_REFER |
        LANDLOCK_ACCESS_FS_MAKE_CHAR | LANDLOCK_ACCESS_FS_MAKE_DIR | LANDLOCK_ACCESS_FS_MAKE_REG |
        LANDLOCK_ACCESS_FS_MAKE_SOCK | LANDLOCK_ACCESS_FS_MAKE_FIFO | LANDLOCK_ACCESS_FS_MAKE_BLOCK |
        LANDLOCK_ACCESS_FS_MAKE_SYM;
    int fd = syscall(SYS_landlock_create_ruleset, &rules, sizeof(rules), 0);
    if (fd < 0) throw std::system_error(errno, std::generic_category(), "offline task requires Landlock ABI 3");
    if (prctl(PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) < 0 || syscall(SYS_landlock_restrict_self, fd, 0) < 0) {
        int error = errno;
        close(fd);
        throw std::system_error(error, std::generic_category(), "offline read-only sandbox");
    }
    close(fd);
}

} // namespace tick
#endif
