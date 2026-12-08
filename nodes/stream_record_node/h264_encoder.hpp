#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <string>

extern "C" {
#include <libavcodec/avcodec.h>
#include <libavutil/frame.h>
#include <libavutil/rational.h>
#include <libswscale/swscale.h>
}

namespace zeroflow::nodes {

struct H264EncoderConfig {
    int width{1920};
    int height{1080};
    int fps{30};
    int64_t bit_rate{4000000};       // 4 Mbps
    int gop_size{30};                // 每 1 秒强制 1 个 IDR 关键帧
    int max_b_frames{0};             // 禁用 B 帧，保证 PTS == DTS 单调递增
    int thread_count{4};             // 控制并行线程，避免吃满 8 核导致瞬时功耗过高
    bool global_header{true};        // 开启 AV_CODEC_FLAG_GLOBAL_HEADER 提取 SPS/PPS
    std::string preset{"ultrafast"}; // 低延迟编码预设
    std::string tune{"zerolatency"}; // 禁用帧级缓存，输入即输出
};

class H264Encoder {
public:
    using PacketCallback = std::function<void(const AVPacket* pkt)>;

    H264Encoder() = default;
    ~H264Encoder();

    H264Encoder(const H264Encoder&) = delete;
    H264Encoder& operator=(const H264Encoder&) = delete;

    [[nodiscard]] bool init(const H264EncoderConfig& cfg);
    void close() noexcept;

    // 接收共享内存中的只读紧凑 BGR24 画面，内部转 YUV420P 并完成 H.264 编码回调
    [[nodiscard]] bool encode_bgr24(const uint8_t* bgr_data,
                                    int width,
                                    int height,
                                    int64_t pts,
                                    const PacketCallback& on_packet);

    // 退出或收尾时排空编码器残留包
    [[nodiscard]] bool flush(const PacketCallback& on_packet);

    [[nodiscard]] const AVCodecContext* codec_ctx() const noexcept { return codec_ctx_; }
    [[nodiscard]] AVRational time_base() const noexcept {
        return codec_ctx_ != nullptr ? codec_ctx_->time_base : AVRational{1, 30};
    }
    [[nodiscard]] const H264EncoderConfig& config() const noexcept { return cfg_; }

private:
    [[nodiscard]] bool drain_packets(const PacketCallback& on_packet);

    H264EncoderConfig cfg_{};
    AVCodecContext* codec_ctx_{nullptr};
    AVFrame* yuv_frame_{nullptr};
    AVPacket* pkt_{nullptr};
    SwsContext* sws_ctx_{nullptr};
};

}  // namespace zeroflow::nodes 