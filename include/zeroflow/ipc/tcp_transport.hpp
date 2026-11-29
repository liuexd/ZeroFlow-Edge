#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

#include "zeroflow/ipc/slot_descriptor.hpp"

namespace zeroflow::ipc {

enum class TcpRecvStatus {
    kOk,
    kPeerClosed,
    kError,
};

// TCP 发布端：监听本地端口，开启 TCP_NODELAY，向已连接下游扇出发送 [32B Header + Payload]
class TcpPublisher {
public:
    explicit TcpPublisher(uint16_t port = 0, std::string bind_ip = "127.0.0.1");
    ~TcpPublisher();

    TcpPublisher(const TcpPublisher&) = delete;
    TcpPublisher& operator=(const TcpPublisher&) = delete;

    [[nodiscard]] bool bind_and_listen(int backlog = 16) noexcept;

    // 阻塞等待至少 expected_clients 个下游完成连接（带超时，防止单测/压测死等）
    [[nodiscard]] bool accept_clients(uint32_t expected_clients,
                                      uint32_t timeout_ms = 3000) noexcept;

    // 向所有已连接客户端广播一帧完整数据；返回成功送达的客户端数
    uint32_t broadcast_frame(const SlotDescriptor& header,
                             const uint8_t* payload,
                             std::size_t payload_bytes) noexcept;

    void close_all() noexcept;

    [[nodiscard]] uint16_t bound_port() const noexcept { return bound_port_; }
    [[nodiscard]] std::size_t client_count() const noexcept { return client_fds_.size(); }

private:
    std::string bind_ip_;
    uint16_t requested_port_{0};
    uint16_t bound_port_{0};
    int listen_fd_{-1};
    std::vector<int> client_fds_;
};

// TCP 订阅端：连接发布端，开启 TCP_NODELAY，复用外部预分配缓冲区接收完整帧
class TcpSubscriber {
public:
    TcpSubscriber(std::string host_ip, uint16_t port);
    ~TcpSubscriber();

    TcpSubscriber(const TcpSubscriber&) = delete;
    TcpSubscriber& operator=(const TcpSubscriber&) = delete;

    [[nodiscard]] bool connect_with_retry(uint32_t timeout_ms = 3000,
                                          uint32_t retry_interval_ms = 10) noexcept;

    // 读取一条完整帧（32B Header + payload_bytes），直接写入调用方复用的 buffer 中
    [[nodiscard]] TcpRecvStatus recv_frame(SlotDescriptor& out_header,
                                           std::vector<uint8_t>& reusable_buf);

    void close_fd() noexcept;

    [[nodiscard]] int fd() const noexcept { return sock_fd_; }

private:
    std::string host_ip_;
    uint16_t port_{0};
    int sock_fd_{-1};
};

}  // namespace zeroflow::ipc