#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

#include "zeroflow/ipc/slot_descriptor.hpp"

namespace zeroflow::ipc {

[[nodiscard]] std::string make_port_socket_path(const std::string& pipeline_name,
                                                const std::string& node_id,
                                                const std::string& port_name);

enum class RecvStatus {
    kOk,
    kWouldBlock,
    kPeerClosed,
    kError,
};

// Publisher tracks each connection by the subscriber_id announced in its
// first SOCK_SEQPACKET message.
class UdsPublisherPort {
public:
    explicit UdsPublisherPort(std::string socket_path);
    ~UdsPublisherPort();

    UdsPublisherPort(const UdsPublisherPort&) = delete;
    UdsPublisherPort& operator=(const UdsPublisherPort&) = delete;

    [[nodiscard]] bool bind_and_listen() noexcept;
    void close_all() noexcept;
    void accept_pending_clients() noexcept;

    // Returns the bit mask of subscribers that accepted this descriptor.
    // A missing bit means the descriptor was not queued for that subscriber.
    uint32_t broadcast(const SlotDescriptor& desc,
                       uint32_t expected_subscriber_mask) noexcept;

    [[nodiscard]] int listen_fd() const noexcept { return listen_fd_; }
    [[nodiscard]] std::size_t client_count() const noexcept { return client_fds_.size(); }
    [[nodiscard]] const std::string& socket_path() const noexcept { return socket_path_; }

private:
    struct ClientConnection {
        int fd{-1};
        uint32_t subscriber_id{0};
    };

    std::string socket_path_;
    int listen_fd_{-1};
    std::vector<ClientConnection> client_fds_;
    std::vector<int> pending_client_fds_;
};

class UdsSubscriberPort {
public:
    explicit UdsSubscriberPort(std::string socket_path);
    ~UdsSubscriberPort();

    UdsSubscriberPort(const UdsSubscriberPort&) = delete;
    UdsSubscriberPort& operator=(const UdsSubscriberPort&) = delete;

    // The subscriber_id handshake is sent before the socket becomes nonblocking.
    [[nodiscard]] bool connect_with_retry(uint32_t timeout_ms = 2000,
                                          uint32_t retry_interval_ms = 10,
                                          uint32_t subscriber_id = 0) noexcept;
    void close_fd() noexcept;

    [[nodiscard]] RecvStatus recv_descriptor(SlotDescriptor& out_desc) noexcept;

    [[nodiscard]] int fd() const noexcept { return sock_fd_; }
    [[nodiscard]] const std::string& socket_path() const noexcept { return socket_path_; }

private:
    std::string socket_path_;
    int sock_fd_{-1};
};

}  // namespace zeroflow::ipc
