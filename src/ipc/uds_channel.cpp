#include "zeroflow/ipc/uds_channel.hpp"

#include <cerrno>
#include <cstring>
#include <fcntl.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>
#include <utility>

#include "zeroflow/ipc/shm_arena.hpp"

namespace zeroflow::ipc {
namespace {

constexpr uint32_t kSubscriberHelloMagic = 0x5A465348u;  // "ZFSH"

struct SubscriberHello {
    uint32_t magic{kSubscriberHelloMagic};
    uint32_t subscriber_id{0};
};

static_assert(sizeof(SubscriberHello) == 8,
              "SubscriberHello must be one compact SOCK_SEQPACKET message");

bool fill_sockaddr_un(const std::string& path, struct sockaddr_un& addr) noexcept {
    if (path.empty() || path.size() >= sizeof(addr.sun_path)) {
        return false;
    }
    std::memset(&addr, 0, sizeof(addr));
    addr.sun_family = AF_UNIX;
    std::memcpy(addr.sun_path, path.c_str(), path.size() + 1);
    return true;
}

bool set_nonblocking(int fd) noexcept {
    const int flags = fcntl(fd, F_GETFL, 0);
    if (flags < 0) {
        return false;
    }
    return fcntl(fd, F_SETFL, flags | O_NONBLOCK) == 0;
}

}  // namespace

std::string make_port_socket_path(const std::string& pipeline_name,
                                  const std::string& node_id,
                                  const std::string& port_name) {
    return "/tmp/zf_" + pipeline_name + "_" + node_id + "_" + port_name + ".sock";
}

UdsPublisherPort::UdsPublisherPort(std::string socket_path)
    : socket_path_(std::move(socket_path)) {}

UdsPublisherPort::~UdsPublisherPort() {
    close_all();
}

bool UdsPublisherPort::bind_and_listen() noexcept {
    if (listen_fd_ >= 0) {
        return true;
    }

    struct sockaddr_un addr {};
    if (!fill_sockaddr_un(socket_path_, addr)) {
        return false;
    }

    const int fd = socket(AF_UNIX, SOCK_SEQPACKET | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    if (fd < 0) {
        return false;
    }

    unlink(socket_path_.c_str());

    if (bind(fd, reinterpret_cast<struct sockaddr*>(&addr), sizeof(addr)) != 0) {
        close(fd);
        return false;
    }

    if (listen(fd, 32) != 0) {
        close(fd);
        unlink(socket_path_.c_str());
        return false;
    }

    listen_fd_ = fd;
    return true;
}

void UdsPublisherPort::close_all() noexcept {
    for (const auto& client : client_fds_) {
        if (client.fd >= 0) {
            close(client.fd);
        }
    }
    client_fds_.clear();

    for (int fd : pending_client_fds_) {
        if (fd >= 0) {
            close(fd);
        }
    }
    pending_client_fds_.clear();

    if (listen_fd_ >= 0) {
        close(listen_fd_);
        listen_fd_ = -1;
        if (!socket_path_.empty()) {
            unlink(socket_path_.c_str());
        }
    }
}

void UdsPublisherPort::accept_pending_clients() noexcept {
    if (listen_fd_ < 0) {
        return;
    }

    while (true) {
        const int cfd = accept4(listen_fd_, nullptr, nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC);
        if (cfd < 0) {
            if (errno == EINTR) {
                continue;
            }
            break;
        }
        pending_client_fds_.push_back(cfd);
    }

    // A connection is not an active subscriber until its identity packet arrives.
    std::size_t idx = 0;
    while (idx < pending_client_fds_.size()) {
        const int cfd = pending_client_fds_[idx];
        SubscriberHello hello{};
        const ssize_t received =
            recv(cfd, &hello, sizeof(hello), MSG_DONTWAIT | MSG_TRUNC);

        if (received < 0 && errno == EINTR) {
            continue;
        }
        if (received < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            ++idx;
            continue;
        }

        if (received != static_cast<ssize_t>(sizeof(hello)) ||
            hello.magic != kSubscriberHelloMagic ||
            hello.subscriber_id >= kMaxSubscribersPerPort) {
            close(cfd);
            pending_client_fds_[idx] = pending_client_fds_.back();
            pending_client_fds_.pop_back();
            continue;
        }

        // A restarted subscriber may reconnect with the same ID. Replace its
        // stale connection instead of allowing two sockets to claim one bit.
        for (std::size_t client_idx = 0; client_idx < client_fds_.size();) {
            if (client_fds_[client_idx].subscriber_id == hello.subscriber_id) {
                close(client_fds_[client_idx].fd);
                client_fds_[client_idx] = client_fds_.back();
                client_fds_.pop_back();
            } else {
                ++client_idx;
            }
        }

        client_fds_.push_back(ClientConnection{cfd, hello.subscriber_id});
        pending_client_fds_[idx] = pending_client_fds_.back();
        pending_client_fds_.pop_back();
    }
}

uint32_t UdsPublisherPort::broadcast(const SlotDescriptor& desc,
                                     uint32_t expected_subscriber_mask) noexcept {
    accept_pending_clients();

    uint32_t delivered_mask = 0;
    std::size_t idx = 0;
    while (idx < client_fds_.size()) {
        const ClientConnection client = client_fds_[idx];
        const uint32_t bit = (1u << client.subscriber_id);

        if ((expected_subscriber_mask & bit) == 0) {
            close(client.fd);
            client_fds_[idx] = client_fds_.back();
            client_fds_.pop_back();
            continue;
        }

        const ssize_t sent =
            send(client.fd, &desc, sizeof(desc), MSG_NOSIGNAL | MSG_DONTWAIT);

        if (sent == static_cast<ssize_t>(sizeof(desc))) {
            delivered_mask |= bit;
            ++idx;
        } else if (sent < 0 && errno == EINTR) {
            continue;
        } else if (sent < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            // Do not block the producer. The caller rolls back this subscriber's
            // reference for the current frame; the connection remains usable.
            ++idx;
        } else {
            close(client.fd);
            client_fds_[idx] = client_fds_.back();
            client_fds_.pop_back();
        }
    }
    return delivered_mask;
}

UdsSubscriberPort::UdsSubscriberPort(std::string socket_path)
    : socket_path_(std::move(socket_path)) {}

UdsSubscriberPort::~UdsSubscriberPort() {
    close_fd();
}

bool UdsSubscriberPort::connect_with_retry(uint32_t timeout_ms,
                                           uint32_t retry_interval_ms,
                                           uint32_t subscriber_id) noexcept {
    if (sock_fd_ >= 0) {
        return true;
    }
    if (subscriber_id >= kMaxSubscribersPerPort) {
        return false;
    }

    struct sockaddr_un addr {};
    if (!fill_sockaddr_un(socket_path_, addr)) {
        return false;
    }

    uint32_t waited_ms = 0;
    while (true) {
        const int fd = socket(AF_UNIX, SOCK_SEQPACKET | SOCK_CLOEXEC, 0);
        if (fd < 0) {
            return false;
        }

        if (connect(fd, reinterpret_cast<struct sockaddr*>(&addr), sizeof(addr)) == 0) {
            const SubscriberHello hello{kSubscriberHelloMagic, subscriber_id};
            ssize_t sent = -1;
            do {
                sent = send(fd, &hello, sizeof(hello), MSG_NOSIGNAL);
            } while (sent < 0 && errno == EINTR);

            if (sent != static_cast<ssize_t>(sizeof(hello))) {
                close(fd);
                return false;
            }
            if (!set_nonblocking(fd)) {
                close(fd);
                return false;
            }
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

void UdsSubscriberPort::close_fd() noexcept {
    if (sock_fd_ >= 0) {
        close(sock_fd_);
        sock_fd_ = -1;
    }
}

RecvStatus UdsSubscriberPort::recv_descriptor(SlotDescriptor& out_desc) noexcept {
    if (sock_fd_ < 0) {
        return RecvStatus::kError;
    }

    while (true) {
        const ssize_t n = recv(sock_fd_, &out_desc, sizeof(out_desc), MSG_DONTWAIT);
        if (n == static_cast<ssize_t>(sizeof(out_desc))) {
            return RecvStatus::kOk;
        }
        if (n == 0) {
            return RecvStatus::kPeerClosed;
        }
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                return RecvStatus::kWouldBlock;
            }
            if (errno == ECONNRESET) {
                return RecvStatus::kPeerClosed;
            }
            return RecvStatus::kError;
        }
        return RecvStatus::kError;
    }
}

}  // namespace zeroflow::ipc
