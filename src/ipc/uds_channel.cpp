#include "zeroflow/ipc/uds_channel.hpp"
#include <algorithm>
#include <cerrno>
#include <cstring>
#include <fcntl.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>
#include <utility>

namespace zeroflow::ipc {
namespace {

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

enum class SendResult {
    kDelivered,
    kWouldBlock,
    kDisconnected,
    kError,
};

SendResult send_descriptor(int fd, const SlotDescriptor& desc) noexcept {
    ssize_t sent;
    do {
        sent = send(fd, &desc, sizeof(desc), MSG_NOSIGNAL | MSG_DONTWAIT);
    } while (sent < 0 && errno == EINTR);

    if (sent == static_cast<ssize_t>(sizeof(desc))) {
        return SendResult::kDelivered;
    }
    if (sent < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
        return SendResult::kWouldBlock;
    }
    if (sent < 0 && (errno == EPIPE || errno == ECONNRESET)) {
        return SendResult::kDisconnected;
    }
    return SendResult::kError;
}

}  // namespace

std::string make_port_socket_path(const std::string& pipeline_name,
                                  const std::string& node_id,
                                  const std::string& port_name) {
    return "/tmp/zf_" + pipeline_name + "_" + node_id + "_" + port_name + ".sock";
}

uint64_t port_key_for_socket_path(const std::string& socket_path) noexcept {
    // FNV-1a gives the same key in the Coordinator and separately exec'd nodes.
    uint64_t hash = 14695981039346656037ULL;
    for (unsigned char ch : socket_path) {
        hash ^= ch;
        hash *= 1099511628211ULL;
    }
    return hash == 0 ? 1 : hash;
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

    // 清理上次异常退出可能残留的同名 socket 文件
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
    for (auto& c : clients_) {
        if (c.fd >= 0) {
            close(c.fd);
        }
    }
    clients_.clear();

    if (listen_fd_ >= 0) {
        close(listen_fd_);
        listen_fd_ = -1;
        if (!socket_path_.empty()) {
            unlink(socket_path_.c_str());
        }
    }
}

void UdsPublisherPort::compact_clients() noexcept {
    clients_.erase(std::remove_if(clients_.begin(), clients_.end(),
                                  [](const ClientEntry& client) { return client.fd < 0; }),
                   clients_.end());
}

void UdsPublisherPort::complete_pending_handshakes() noexcept {
    for (auto& client : clients_) {
        if (client.fd < 0 || client.handshake_done) {
            continue;
        }

        SubscriberHello hello{};
        ssize_t received;
        do {
            received = recv(client.fd, &hello, sizeof(hello), MSG_DONTWAIT | MSG_TRUNC);
        } while (received < 0 && errno == EINTR);

        if (received < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            continue;
        }
        if (received != static_cast<ssize_t>(sizeof(hello)) ||
            hello.magic != kSubscriberHelloMagic ||
            (hello.subscriber_id >= kMaxUdsSubscribers &&
             hello.subscriber_id != kUnassignedSubscriberId)) {
            close(client.fd);
            client.fd = -1;
            continue;
        }

        if (hello.subscriber_id < kMaxUdsSubscribers) {
            for (auto& old : clients_) {
                if (old.fd >= 0 && old.handshake_done &&
                    old.subscriber_id == hello.subscriber_id) {
                    close(old.fd);
                    old.fd = -1;
                }
            }
        }

        client.subscriber_id = hello.subscriber_id;
        client.handshake_done = true;
    }
}

uint32_t UdsPublisherPort::prune_disconnected_clients() noexcept {
    uint32_t disconnected = 0;
    for (auto& client : clients_) {
        if (client.fd < 0 || !client.handshake_done) {
            continue;
        }

        char probe{};
        ssize_t received;
        do {
            received = recv(client.fd, &probe, sizeof(probe), MSG_PEEK | MSG_DONTWAIT);
        } while (received < 0 && errno == EINTR);

        if (received < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            continue;
        }
        // The subscriber sends no further packets after the hello.
        if (client.subscriber_id < kMaxUdsSubscribers) {
            disconnected |= uint32_t{1} << client.subscriber_id;
        }
        close(client.fd);
        client.fd = -1;
    }
    return disconnected;
}

uint32_t UdsPublisherPort::refresh_clients() noexcept {
    if (listen_fd_ < 0) {
        return 0;
    }
    while (true) {
        const int fd = accept4(listen_fd_, nullptr, nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC);
        if (fd < 0) {
            if (errno == EINTR) {
                continue;
            }
            break;
        }
        clients_.push_back(ClientEntry{fd});
    }

    complete_pending_handshakes();
    const uint32_t disconnected = prune_disconnected_clients();
    compact_clients();
    return disconnected;
}

void UdsPublisherPort::accept_pending_clients() noexcept {
    (void)refresh_clients();
}

std::size_t UdsPublisherPort::client_count() const noexcept {
    return static_cast<std::size_t>(std::count_if(
        clients_.begin(), clients_.end(),
        [](const ClientEntry& client) { return client.handshake_done; }));
}

uint32_t UdsPublisherPort::active_subscriber_mask() noexcept {
    accept_pending_clients();
    uint32_t mask = 0;
    for (const auto& client : clients_) {
        if (client.handshake_done && client.subscriber_id < kMaxUdsSubscribers) {
            mask |= uint32_t{1} << client.subscriber_id;
        }
    }
    return mask;
}

uint32_t UdsPublisherPort::broadcast(const SlotDescriptor& desc) noexcept {
    accept_pending_clients();

    uint32_t delivered = 0;
    for (auto& client : clients_) {
        if (!client.handshake_done) {
            continue;
        }

        const SendResult result = send_descriptor(client.fd, desc);
        if (result == SendResult::kDelivered) {
            ++delivered;
        } else if (result != SendResult::kWouldBlock) {
            close(client.fd);
            client.fd = -1;
        }
    }

    compact_clients();
    return delivered;
}

BroadcastReport UdsPublisherPort::broadcast_to_mask(const SlotDescriptor& desc,
                                                     uint32_t target_mask) noexcept {
    BroadcastReport report{};
    report.disconnected_mask = refresh_clients() & target_mask;
    uint32_t delivered_mask = 0;

    for (auto& client : clients_) {
        if (!client.handshake_done || client.subscriber_id >= kMaxUdsSubscribers) {
            continue;
        }
        const uint32_t bit = uint32_t{1} << client.subscriber_id;
        if ((target_mask & bit) == 0) {
            continue;
        }

        const SendResult result = send_descriptor(client.fd, desc);
        if (result == SendResult::kDelivered) {
            delivered_mask |= bit;
            ++report.delivered_count;
        } else if (result == SendResult::kWouldBlock) {
            report.eagain_mask |= bit;
        } else {
            if (result == SendResult::kDisconnected) {
                report.disconnected_mask |= bit;
            }
            close(client.fd);
            client.fd = -1;
        }
    }

    compact_clients();
    report.failed_mask = target_mask & ~delivered_mask;
    report.disconnected_mask &= report.failed_mask & ~report.eagain_mask;
    return report;
}

UdsSubscriberPort::UdsSubscriberPort(std::string socket_path, uint32_t subscriber_id)
    : socket_path_(std::move(socket_path)), subscriber_id_(subscriber_id) {}

UdsSubscriberPort::~UdsSubscriberPort() {
    close_fd();
}

bool UdsSubscriberPort::connect_with_retry(uint32_t timeout_ms,
                                           uint32_t retry_interval_ms) noexcept {
    if (sock_fd_ >= 0) {
        return true;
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
            // 连接建立后立即发送 8B 身份握手包，将 fd 与 subscriber_id 绑定
            const SubscriberHello hello{kSubscriberHelloMagic, subscriber_id_};
            ssize_t sent;
            do {
                sent = send(fd, &hello, sizeof(hello), MSG_NOSIGNAL);
            } while (sent < 0 && errno == EINTR);
            if (sent != static_cast<ssize_t>(sizeof(hello)) || !set_nonblocking(fd)) {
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
        const ssize_t n = recv(sock_fd_, &out_desc, sizeof(out_desc), MSG_DONTWAIT | MSG_TRUNC);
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
        // 非完整 32 字节报文视为协议异常
        return RecvStatus::kError;
    }
}

}  // namespace zeroflow::ipc
