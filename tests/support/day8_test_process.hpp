#pragma once

#include <cerrno>
#include <chrono>
#include <csignal>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>

namespace zeroflow::test_support {

class ChildProcess {
public:
    explicit ChildProcess(std::chrono::milliseconds cleanup_grace = std::chrono::seconds(2))
        : cleanup_grace_(cleanup_grace) {}
    ChildProcess(const ChildProcess&) = delete;
    ChildProcess& operator=(const ChildProcess&) = delete;

    ~ChildProcess() {
        if (pid_ > 0) {
            (void)signal(SIGTERM);
            if (!wait_for_exit(cleanup_grace_) && pid_ > 0) {
                (void)signal(SIGKILL);
                while (waitpid(pid_, nullptr, 0) < 0 && errno == EINTR) {
                }
            }
        }
    }

    template <typename Run>
    bool start(Run&& run) {
        pid_ = fork();
        if (pid_ == 0) {
            _exit(run());
        }
        return pid_ > 0;
    }

    [[nodiscard]] pid_t pid() const noexcept { return pid_; }

    [[nodiscard]] bool signal(int sig) const noexcept {
        return pid_ > 0 && kill(pid_, sig) == 0;
    }

    bool wait_for_exit(std::chrono::milliseconds timeout) {
        if (pid_ <= 0) {
            return false;
        }
        const auto deadline = std::chrono::steady_clock::now() + timeout;
        do {
            const pid_t result = waitpid(pid_, &status_, WNOHANG);
            if (result == pid_) {
                pid_ = -1;
                return true;
            }
            if (result < 0 && errno != EINTR) {
                if (errno == ECHILD) {
                    pid_ = -1;
                }
                return false;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        } while (std::chrono::steady_clock::now() < deadline);
        return false;
    }

    [[nodiscard]] bool exited_successfully() const noexcept {
        return WIFEXITED(status_) && WEXITSTATUS(status_) == 0;
    }

private:
    std::chrono::milliseconds cleanup_grace_;
    pid_t pid_{-1};
    int status_{-1};
};

}  // namespace zeroflow::test_support
