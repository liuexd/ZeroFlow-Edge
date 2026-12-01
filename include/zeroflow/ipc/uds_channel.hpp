#pragma once

#include <cstdint>
#include <string>
#include <vector>

#include "zeroflow/ipc/slot_descriptor.hpp"

namespace zeroflow::ipc {

constexpr uint32_t kMaxUdsSubscribers = 32;
constexpr uint32_t kUnassignedSubscriberId = 0xFFFFFFFFu;
constexpr uint32_t kSubscriberHelloMagic = 0x5A46484Cu;  // "ZFHL"

struct SubscriberHello {
    uint32_t magic{kSubscriberHelloMagic};
    uint32_t subscriber_id{kUnassignedSubscriberId};
};
static_assert(sizeof(SubscriberHello) == 8, "SubscriberHello must be 8 bytes");

[[nodiscard]] std::string make_port_socket_path(const std::string& pipeline_name,
                                                const std::string& node_id,
                                                const std::string& port_name);

[[nodiscard]] uint64_t port_key_for_socket_path(const std::string& socket_path) noexcept;

enum class RecvStatus {
    kOk,
    kWouldBlock,
    kPeerClosed,
    kError,
};

struct BroadcastReport {
    uint32_t delivered_count{0};
    uint32_t failed_mask{0};        // 未成功送达的所有目标 subscriber bit（需上层回滚 ref_count）
    uint32_t eagain_mask{0};        // 因接收队列满返回 EAGAIN 的 subscriber bit
    uint32_t disconnected_mask{0};  // 因 EPIPE/ECONNRESET 断连被剔除的 subscriber bit
};

class UdsPublisherPort {
public:
    explicit UdsPublisherPort(std::string socket_path);
    ~UdsPublisherPort();

    UdsPublisherPort(const UdsPublisherPort&) = delete;
    UdsPublisherPort& operator=(const UdsPublisherPort&) = delete;

    [[nodiscard]] bool bind_and_listen() noexcept;
    void close_all() noexcept;

    // 接收新连接、完成非阻塞握手，并主动探测剔除已断开对端
    void accept_pending_clients() noexcept;

    // 返回当前已在线且完成握手的合法 subscriber_id (0..31) 位掩码
    [[nodiscard]] uint32_t active_subscriber_mask() noexcept;

    // 兼容旧接口：向所有已完成握手的客户端广播（含未绑定 sub_id 的压测客户端）
    uint32_t broadcast(const SlotDescriptor& desc) noexcept;

    // 生产接口：仅向 target_mask 指定的订阅者发送，并精确回报需回滚的 failed_mask
    [[nodiscard]] BroadcastReport broadcast_to_mask(const SlotDescriptor& desc,
                                                    uint32_t target_mask) noexcept;

    [[nodiscard]] int listen_fd() const noexcept { return listen_fd_; }
    [[nodiscard]] std::size_t client_count() const noexcept;
    [[nodiscard]] const std::string& socket_path() const noexcept { return socket_path_; }

private:
    struct ClientEntry {
        int fd{-1};
        uint32_t subscriber_id{kUnassignedSubscriberId};
        bool handshake_done{false};
    };

    [[nodiscard]] uint32_t refresh_clients() noexcept;
    void complete_pending_handshakes() noexcept;
    [[nodiscard]] uint32_t prune_disconnected_clients() noexcept;
    void compact_clients() noexcept;

    std::string socket_path_;
    int listen_fd_{-1};
    std::vector<ClientEntry> clients_;
};

class UdsSubscriberPort {
public:
    explicit UdsSubscriberPort(std::string socket_path,
                               uint32_t subscriber_id = kUnassignedSubscriberId);
    ~UdsSubscriberPort();

    UdsSubscriberPort(const UdsSubscriberPort&) = delete;
    UdsSubscriberPort& operator=(const UdsSubscriberPort&) = delete;

    [[nodiscard]] bool connect_with_retry(uint32_t timeout_ms = 2000,
                                          uint32_t retry_interval_ms = 10) noexcept;
    void close_fd() noexcept;

    [[nodiscard]] RecvStatus recv_descriptor(SlotDescriptor& out_desc) noexcept;

    [[nodiscard]] int fd() const noexcept { return sock_fd_; }
    [[nodiscard]] uint32_t subscriber_id() const noexcept { return subscriber_id_; }
    [[nodiscard]] const std::string& socket_path() const noexcept { return socket_path_; }

private:
    std::string socket_path_;
    uint32_t subscriber_id_{kUnassignedSubscriberId};
    int sock_fd_{-1};
};

}  // namespace zeroflow::ipc
