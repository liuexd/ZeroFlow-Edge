#pragma once

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <mutex>
#include <string>
#include <thread>

extern "C" {
#include <libavcodec/avcodec.h>
#include <libavformat/avformat.h>
#include <libavutil/rational.h>
}

namespace zeroflow::nodes {

struct RtspPusherConfig {
    std::string rtsp_url;
    std::size_t max_queue_size{30};      // 最多缓存 1 秒包，满则 Drop-Newest 并等待下一个 IDR
    uint32_t io_timeout_ms{1500};        // AVIOInterruptCB 单次 I/O 超时上限
    uint32_t reconnect_interval_ms{2000};
};

// 独立后台线程 RTSP 推流器：支持 AVIOInterruptCB 超时打断、断网降级丢包与自动重连
class RtspPusher {
public:
    RtspPusher() = default;
    ~RtspPusher();

    RtspPusher(const RtspPusher&) = delete;
    RtspPusher& operator=(const RtspPusher&) = delete;

    [[nodiscard]] bool start(const RtspPusherConfig& cfg,
                             const AVCodecContext* enc_ctx,
                             AVRational src_time_base);
    void stop() noexcept;

    // 非阻塞入队（供 OperatorNode 编码主循环调用，绝不阻塞主线程）
    bool enqueue(const AVPacket* pkt) noexcept;

    [[nodiscard]] bool is_connected() const noexcept {
        return connected_.load(std::memory_order_relaxed);
    }
    [[nodiscard]] uint64_t sent_packets() const noexcept {
        return sent_packets_.load(std::memory_order_relaxed);
    }
    [[nodiscard]] uint64_t dropped_packets() const noexcept {
        return dropped_packets_.load(std::memory_order_relaxed);
    }
    [[nodiscard]] uint64_t reconnect_count() const noexcept {
        return reconnect_count_.load(std::memory_order_relaxed);
    }

private:
    static int avio_interrupt_cb(void* opaque) noexcept;
    static uint64_t steady_now_ns() noexcept;

    void arm_io_deadline() noexcept;
    void disarm_io_deadline() noexcept;

    void worker_loop();
    bool open_connection();
    void close_connection(bool write_trailer) noexcept;

    RtspPusherConfig cfg_{};
    AVCodecParameters* codecpar_{nullptr};
    AVRational src_time_base_{1, 30};

    AVFormatContext* fmt_ctx_{nullptr};
    AVStream* stream_{nullptr};

    std::mutex mu_;
    std::condition_variable cv_;
    std::deque<AVPacket*> queue_;
    bool drop_until_idr_{false};

    std::atomic<bool> running_{false};
    std::atomic<bool> stop_requested_{false};
    std::atomic<bool> connected_{false};
    std::atomic<uint64_t> io_deadline_ns_{0};

    std::atomic<uint64_t> sent_packets_{0};
    std::atomic<uint64_t> dropped_packets_{0};
    std::atomic<uint64_t> reconnect_count_{0};

    std::thread worker_;
};

}  // namespace zeroflow::nodes
