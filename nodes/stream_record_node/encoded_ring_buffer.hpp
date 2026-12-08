#pragma once

#include <cstddef>
#include <cstdint>
#include <deque>
#include <vector>

extern "C" {
#include <libavcodec/packet.h>
#include <libavutil/rational.h>
}

namespace zeroflow::nodes {

// 编码包级环形预录缓冲：仅存 H.264 压缩包，支持按时间回溯并向前对齐到 IDR 关键帧
class EncodedRingBuffer {
    public:
    explicit EncodedRingBuffer(std::size_t max_packets = 210,
                              AVRational time_base = AVRational{1, 30}) noexcept;
    
    ~EncodedRingBuffer();

    EncodedRingBuffer(const EncodedRingBuffer&) = delete;
    EncodedRingBuffer& operator=(const EncodedRingBuffer&) = delete;

    // 克隆并入队；超容量上限时弹出队头并调用 av_packet_free 释放
    [[nodiscard]] bool push(const AVPacket* pkt) noexcept;

    // 从队尾回溯至少 min_sec 秒，并继续前探对齐到最近的 IDR 关键帧，返回克隆包序列
    // 调用方使用完毕后必须调用 EncodedRingBuffer::free_packets() 释放
    [[nodiscard]] std::vector<AVPacket*> extract_pre_event_packets(
        double min_sec = 5.0) const noexcept;

    void clear() noexcept;

    [[nodiscard]] std::size_t size() const noexcept {return buffer_.size();}
    [[nodiscard]] std::size_t capacity() const noexcept {return max_packets_;}
    [[nodiscard]] std::size_t total() const noexcept {return total_bytes_;}
    [[nodiscard]] bool empty() const noexcept {return buffer_.empty();}
    [[nodiscard]] std::size_t total_bytes() const noexcept { return total_bytes_; }

    static void free_packets(std::vector<AVPacket*>& packets) noexcept;

private:
    std::size_t max_packets_{210};
    AVRational time_base_{1, 30};
    std::deque<AVPacket*> buffer_;
    std::size_t total_bytes_{0};
};

}// namespace zeroflow::nodes