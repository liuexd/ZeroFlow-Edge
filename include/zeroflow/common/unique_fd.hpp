#pragma once

#include <cerrno>
#include <fcntl.h>
#include <unistd.h>
#include <utility>

namespace zeroflow::common {

// 轻量 RAII 文件描述符封装：禁止拷贝、支持移动、析构自动安全关闭并保护 errno
class UniqueFd {
public:
    explicit UniqueFd(int fd = -1) noexcept : fd_(fd) {}
    ~UniqueFd() { reset(); }

    UniqueFd(const UniqueFd&) = delete;
    UniqueFd& operator=(const UniqueFd&) = delete;

    UniqueFd(UniqueFd&& other) noexcept : fd_(std::exchange(other.fd_, -1)) {}

    UniqueFd& operator=(UniqueFd&& other) noexcept {
        if (this != &other) {
            reset(std::exchange(other.fd_, -1));
        }
        return *this;
    }

    void reset(int new_fd = -1) noexcept {
        if (fd_ == new_fd) {
            return;
        }
        if (fd_ >= 0) {
            const int saved_errno = errno;
            ::close(fd_);
            errno = saved_errno;
        }
        fd_ = new_fd;
    }

    [[nodiscard]] int release() noexcept { return std::exchange(fd_, -1); }
    [[nodiscard]] int get() const noexcept { return fd_; }
    [[nodiscard]] bool valid() const noexcept { return fd_ >= 0; }
    explicit operator bool() const noexcept { return valid(); }

    // 显式补加 FD_CLOEXEC，防止 fork() + execvp() 时被子进程意外继承
    [[nodiscard]] bool set_cloexec() noexcept {
        if (fd_ < 0) {
            return false;
        }
        const int flags = ::fcntl(fd_, F_GETFD);
        if (flags < 0) {
            return false;
        }
        return ::fcntl(fd_, F_SETFD, flags | FD_CLOEXEC) == 0;
    }

private:
    int fd_{-1};
};

}  // namespace zeroflow::common
