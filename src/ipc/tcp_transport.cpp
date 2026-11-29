#include "zeroflow/ipc/tcp_transport.hpp"

#include <arpa/inet.h>
#include <cerrno>
#include <cstring>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>
#include <utility>

#include "zeroflow/common/clock.hpp"

namespace zeroflow::ipc {
namespace {

constexpr int kSocketBufBytes = 8 * 1024 * 1024;  // 8 MiB 内核收发缓冲提示

void tune_tcp_socket(int fd) noexcept {
    int one = 1;
    (void)setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
    (void)setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &kSocketBufBytes, sizeof(kSocketBufBytes));
    (void)setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &kSocketBufBytes, sizeof(kSocketBufBytes));
}

bool send_exact(int fd, const void* data, std::size_t bytes) noexcept {
    const auto* ptr = static_cast<const uint8_t*>(data);
    std::size_t sent_total = 0;
    while (sent_total < bytes) {
        const ssize_t n =
            send(fd, ptr + sent_total, bytes - sent_total, MSG_NOSIGNAL);
        if (n > 0) {
            sent_total += static_cast<std::size_t>(n);
        } else if (n < 0 && errno == EINTR) {
            continue;
        } else {
            return false;
        }
    }
    return true;
}

TcpRecvStatus recv_exact(int fd, void* data, std::size_t bytes) noexcept {
    auto* ptr = static_cast<uint8_t*>(data);
    std::size_t recvd_total = 0;
    while (recvd_total < bytes) {
        const ssize_t n = recv(fd, ptr + recvd_total, bytes - recvd_total, 0);
        if (n > 0) {
            recvd_total += static_cast<std::size_t>(n);
        } else if (n == 0) {
            return TcpRecvStatus::kPeerClosed;
        } else if (errno == EINTR) {
            continue;
        } else {
            return TcpRecvStatus::kError;
        }
    }
    return TcpRecvStatus::kOk;
}

}  // namespace

TcpPublisher::TcpPublisher(uint16_t port, std::string bind_ip)
    : bind_ip_(std::move(bind_ip)), requested_port_(port) {}

TcpPublisher::~TcpPublisher() {
    close_all();
}

bool TcpPublisher::bind_and_listen(int backlog) noexcept {
    if (listen_fd_ >= 0) {
        return true;
    }

    const int fd = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (fd < 0) {
        return false;
    }

    int reuse = 1;
    (void)setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse));

    struct sockaddr_in addr {};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(requested_port_);
    if (inet_pton(AF_INET, bind_ip_.c_str(), &addr.sin_addr) != 1) {
        close(fd);
        return false;
    }

    if (bind(fd, reinterpret_cast<struct sockaddr*>(&addr), sizeof(addr)) != 0) {
        close(fd);
        return false;
    }

    if (listen(fd, backlog) != 0) {
        close(fd);
        return false;
    }

    struct sockaddr_in actual {};
    socklen_t actual_len = sizeof(actual);
    if (getsockname(fd, reinterpret_cast<struct sockaddr*>(&actual), &actual_len) != 0) {
        close(fd);
        return false;
    }

    bound_port_ = ntohs(actual.sin_port);
    listen_fd_ = fd;
    return true;
}

bool TcpPublisher::accept_clients(uint32_t expected_clients,
                                  uint32_t timeout_ms) noexcept {
    if (listen_fd_ < 0) {
        return false;
    }

    const uint64_t deadline_ns =
        common::now_monotonic_ns() + static_cast<uint64_t>(timeout_ms) * 1000000ULL;

    while (client_fds_.size() < expected_clients) {
        const uint64_t now_ns = common::now_monotonic_ns();
        if (now_ns >= deadline_ns) {
            return false;
        }
        const int remain_ms = static_cast<int>((deadline_ns - now_ns) / 1000000ULL) + 1;

        struct pollfd pfd {};
        pfd.fd = listen_fd_;
        pfd.events = POLLIN;
        const int rc = poll(&pfd, 1, remain_ms);
        if (rc < 0) {
            if (errno == EINTR) {
                continue;
            }
            return false;
        }
        if (rc == 0) {
            return false;
        }

        const int cfd = accept4(listen_fd_, nullptr, nullptr, SOCK_CLOEXEC);
        if (cfd < 0) {
            if (errno == EINTR) {
                continue;
            }
            return false;
        }

        tune_tcp_socket(cfd);
        client_fds_.push_back(cfd);
    }

    return true;
}

uint32_t TcpPublisher::broadcast_frame(const SlotDescriptor& header,
                                       const uint8_t* payload,
                                       std::size_t payload_bytes) noexcept {
    uint32_t delivered = 0;
    std::size_t idx = 0;
    while (idx < client_fds_.size()) {
        const int cfd = client_fds_[idx];
        const bool ok_hdr = send_exact(cfd, &header, sizeof(header));
        const bool ok_body =
            ok_hdr && (payload_bytes == 0 || send_exact(cfd, payload, payload_bytes));

        if (ok_body) {
            ++delivered;
            ++idx;
        } else {
            close(cfd);
            client_fds_[idx] = client_fds_.back();
            client_fds_.pop_back();
        }
    }
    return delivered;
}

void TcpPublisher::close_all() noexcept {
    for (int cfd : client_fds_) {
        if (cfd >= 0) {
            close(cfd);
        }
    }
    client_fds_.clear();

    if (listen_fd_ >= 0) {
        close(listen_fd_);
        listen_fd_ = -1;
    }
    bound_port_ = 0;
}

TcpSubscriber::TcpSubscriber(std::string host_ip, uint16_t port)
    : host_ip_(std::move(host_ip)), port_(port) {}

TcpSubscriber::~TcpSubscriber() {
    close_fd();
}

bool TcpSubscriber::connect_with_retry(uint32_t timeout_ms,
                                       uint32_t retry_interval_ms) noexcept {
    if (sock_fd_ >= 0) {
        return true;
    }

    struct sockaddr_in addr {};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port_);
    if (inet_pton(AF_INET, host_ip_.c_str(), &addr.sin_addr) != 1) {
        return false;
    }

    uint32_t waited_ms = 0;
    while (true) {
        const int fd = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
        if (fd < 0) {
            return false;
        }

        if (connect(fd, reinterpret_cast<struct sockaddr*>(&addr), sizeof(addr)) == 0) {
            tune_tcp_socket(fd);
            sock_fd_ = fd;
            return true;
        }

        close(fd);
        if (waited_ms >= timeout_ms) {
            return false;
        }
        usleep(retry_interval_ms * 1000u);
        waited_ms += retry_interval_ms;
    }
}

TcpRecvStatus TcpSubscriber::recv_frame(SlotDescriptor& out_header,
                                        std::vector<uint8_t>& reusable_buf) {
    if (sock_fd_ < 0) {
        return TcpRecvStatus::kError;
    }

    const TcpRecvStatus hdr_st = recv_exact(sock_fd_, &out_header, sizeof(out_header));
    if (hdr_st != TcpRecvStatus::kOk) {
        return hdr_st;
    }

    if (out_header.payload_bytes == 0) {
        reusable_buf.clear();
        return TcpRecvStatus::kOk;
    }

    // 复用已有 capacity：只要预分配了 6.22 MB，整个压测期间零动态内存重分配
    reusable_buf.resize(out_header.payload_bytes);
    return recv_exact(sock_fd_, reusable_buf.data(), out_header.payload_bytes);
}

void TcpSubscriber::close_fd() noexcept {
    if (sock_fd_ >= 0) {
        close(sock_fd_);
        sock_fd_ = -1;
    }
}

}  // namespace zeroflow::ipc