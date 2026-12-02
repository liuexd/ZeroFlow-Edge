#pragma once

#include <atomic>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

#include "zeroflow/common/unique_fd.hpp"
#include "zeroflow/ipc/shm_arena.hpp"
#include "zeroflow/ipc/uds_channel.hpp"

namespace zeroflow::core {

struct InputEndpointSpec {
    std::string local_port;
    std::string socket_path;
    uint32_t subscriber_id{0};
};

struct OutputEndpointSpec {
    std::string port_name;
    std::string socket_path;
    uint32_t subscriber_mask{0};
};

struct NodeRuntimeConfig {
    std::string pipeline_name;
    std::string pool_name;
    std::string node_id;
    uint32_t tick_interval_ms{0};  // >0 时启用 timerfd 周期触发 on_timer()
    uint32_t connect_timeout_ms{2000};
    std::vector<InputEndpointSpec> inputs;
    std::vector<OutputEndpointSpec> outputs;
    uint32_t max_inflight_per_subscriber{2};
};

class OperatorNode {
public:
    explicit OperatorNode(NodeRuntimeConfig config);
    virtual ~OperatorNode();

    OperatorNode(const OperatorNode&) = delete;
    OperatorNode& operator=(const OperatorNode&) = delete;

    // 启动算子主循环（阻塞直至收到 SIGINT/SIGTERM 或调用 request_stop()）
    [[nodiscard]] int run();

    void request_stop() noexcept {
        stop_requested_.store(true, std::memory_order_release);
    }
    [[nodiscard]] uint64_t rolled_back_sends() const noexcept { return rolled_back_sends_; }
    [[nodiscard]] uint64_t shed_slow_subscriber_frames() const noexcept {
        return shed_slow_sub_frames_;
    }

protected:
    // 子类可重写的生命周期与事件回调
    [[nodiscard]] virtual bool on_init() { return true; }

    virtual void on_input(const std::string& /*local_port*/,
                          const ipc::SlotDescriptor& /*desc*/,
                          ipc::ReadOnlySlot /*slot*/) {}

    virtual void on_timer() {}

    virtual void on_shutdown() {}

    // 供子类调用的零拷贝生产辅助接口
    [[nodiscard]] std::optional<ipc::WritableSlot> allocate_output_slot() noexcept;

    [[nodiscard]] bool publish_output(const std::string& output_port,
                                      const ipc::WritableSlot& slot,
                                      uint32_t payload_bytes,
                                      uint64_t frame_seq,
                                      uint64_t timestamp_us,
                                      uint16_t width,
                                      uint16_t height,
                                      ipc::PixelFormat fmt) noexcept;

    [[nodiscard]] const NodeRuntimeConfig& config() const noexcept { return config_; }

private:
    struct InputBindingRuntime {
        InputEndpointSpec spec;
        std::unique_ptr<ipc::UdsSubscriberPort> sub_port;
    };

    struct OutputBindingRuntime {
        OutputEndpointSpec spec;
        std::unique_ptr<ipc::UdsPublisherPort> pub_port;
        uint64_t source_port_key{0};
    };

    bool setup_signal_fd() noexcept;
    bool setup_timer_fd() noexcept;
    void cleanup_runtime() noexcept;

    NodeRuntimeConfig config_;
    std::atomic<bool> stop_requested_{false};

    std::unique_ptr<ipc::PosixShmArena> arena_;
    std::vector<InputBindingRuntime> input_runtimes_;
    std::unordered_map<int, std::size_t> fd_to_input_idx_;
    std::unordered_map<std::string, OutputBindingRuntime> output_runtimes_;
    uint64_t rolled_back_sends_{0};
    uint64_t shed_slow_sub_frames_{0};

    common::UniqueFd epoll_fd_;
    common::UniqueFd signal_fd_;
    common::UniqueFd timer_fd_;
};

}  // namespace zeroflow::core
