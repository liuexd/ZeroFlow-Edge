#include "encoded_ring_buffer.hpp"

extern "C" {
#include <libavutil/avutil.h>
}

#include <cmath>
#include <optional>

namespace zeroflow::nodes {

EncodedRingBuffer::EncodedRingBuffer(std::size_t max_packets,
                                     AVRational time_base) noexcept
    : max_packets_(max_packets > 0 ? max_packets : 1), time_base_(time_base) {}

EncodedRingBuffer::~EncodedRingBuffer() {
    clear();
}

void EncodedRingBuffer::clear() noexcept {
    while (!buffer_.empty()) {
        AVPacket* pkt = buffer_.front();
        buffer_.pop_front();
        av_packet_free(&pkt);
    }
    total_bytes_ = 0;
}

bool EncodedRingBuffer::push(const AVPacket* pkt) noexcept {
    if (pkt == nullptr) {
        return false;
    }

    AVPacket* cloned = av_packet_clone(pkt);
    if (cloned == nullptr) {
        return false;
    }

    // 超出容量上限：淘汰最旧数据包并安全释放内存
    while (buffer_.size() >= max_packets_) {
        AVPacket* oldest = buffer_.front();
        buffer_.pop_front();
        if (oldest != nullptr) {
            if (oldest->size > 0 &&
                total_bytes_ >= static_cast<std::size_t>(oldest->size)) {
                total_bytes_ -= static_cast<std::size_t>(oldest->size);
            }
            av_packet_free(&oldest);
        }
    }

    buffer_.push_back(cloned);
    if (cloned->size > 0) {
        total_bytes_ += static_cast<std::size_t>(cloned->size);
    }
    return true;
}

std::vector<AVPacket*> EncodedRingBuffer::extract_pre_event_packets(
    double min_sec) const noexcept {
    if (buffer_.empty()) {
        return {};
    }

    const int64_t newest_pts = buffer_.back()->pts;
    const double sec_per_tick =
        (time_base_.num > 0 && time_base_.den > 0) ? av_q2d(time_base_) : 0.0;
    const int64_t required_ticks =
        (min_sec > 0.0 && sec_per_tick > 0.0)
            ? static_cast<int64_t>(std::llround(min_sec / sec_per_tick))
            : 0;

    std::size_t cut_idx = 0;
    if (newest_pts != AV_NOPTS_VALUE) {
        // 1. 从队尾向前回溯，定位到恰好满足 >= min_sec 的切割点（无有符号下溢）
        for (std::size_t i = buffer_.size(); i > 0; --i) {
            const std::size_t idx = i - 1;
            const int64_t pkt_pts = buffer_[idx]->pts;
            if (pkt_pts != AV_NOPTS_VALUE &&
                pkt_pts <= newest_pts &&
                (newest_pts - pkt_pts) >= required_ticks) {
                cut_idx = idx;
                break;
            }
        }
    } else if (required_ticks > 0 && buffer_.size() > static_cast<std::size_t>(required_ticks)) {
        cut_idx = buffer_.size() - 1u - static_cast<std::size_t>(required_ticks);
    }

    // 2. 从切割点继续向前探查，寻找最近的 IDR 关键帧 (AV_PKT_FLAG_KEY)
    std::optional<std::size_t> idr_idx;
    for (std::size_t i = cut_idx + 1; i > 0; --i) {
        const std::size_t idx = i - 1;
        if ((buffer_[idx]->flags & AV_PKT_FLAG_KEY) != 0) {
            idr_idx = idx;
            break;
        }
    }

    // 3. 兜底策略：若切割点之前无关键帧（如刚启动不久），向后取缓冲内最早的 IDR
    if (!idr_idx.has_value()) {
        for (std::size_t idx = cut_idx + 1; idx < buffer_.size(); ++idx) {
            if ((buffer_[idx]->flags & AV_PKT_FLAG_KEY) != 0) {
                idr_idx = idx;
                break;
            }
        }
    }

    if (!idr_idx.has_value()) {
        return {};
    }

    // 4. 从对齐后的 IDR 起点克隆至队尾返回
    std::vector<AVPacket*> result;
    result.reserve(buffer_.size() - *idr_idx);
    for (std::size_t idx = *idr_idx; idx < buffer_.size(); ++idx) {
        AVPacket* cloned = av_packet_clone(buffer_[idx]);
        if (cloned == nullptr) {
            free_packets(result);
            return {};
        }
        result.push_back(cloned);
    }
    return result;
}

void EncodedRingBuffer::free_packets(std::vector<AVPacket*>& packets) noexcept {
    for (AVPacket*& pkt : packets) {
        if (pkt != nullptr) {
            av_packet_free(&pkt);
        }
    }
    packets.clear();
}

}  // namespace zeroflow::nodes
