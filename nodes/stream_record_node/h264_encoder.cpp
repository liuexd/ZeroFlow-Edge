#include "h264_encoder.hpp"

extern "C" {
#include <libavutil/error.h>
#include <libavutil/opt.h>
#include <libavutil/pixfmt.h>
}

#include <cstdio>

namespace zeroflow::nodes {
namespace {

std::string av_err_string(int errnum) {
    char buf[AV_ERROR_MAX_STRING_SIZE]{};
    av_strerror(errnum, buf, sizeof(buf));
    return std::string(buf);
}

}  // namespace

H264Encoder::~H264Encoder() {
    close();
}

void H264Encoder::close() noexcept {
    if (sws_ctx_ != nullptr) {
        sws_freeContext(sws_ctx_);
        sws_ctx_ = nullptr;
    }
    if (pkt_ != nullptr) {
        av_packet_free(&pkt_);
    }
    if (yuv_frame_ != nullptr) {
        av_frame_free(&yuv_frame_);
    }
    if (codec_ctx_ != nullptr) {
        avcodec_free_context(&codec_ctx_);
    }
}

// ======================== 🟡 libx264 低延迟核心参数配置（理解并会改） ========================

bool H264Encoder::init(const H264EncoderConfig& cfg) {
    close();
    cfg_ = cfg;

    if (cfg_.width <= 0 || cfg_.height <= 0 || cfg_.fps <= 0) {
        std::fprintf(stderr, "[H264Encoder] Invalid resolution or fps\n");
        return false;
    }

    const AVCodec* encoder = avcodec_find_encoder_by_name("libx264");
    if (encoder == nullptr) {
        encoder = avcodec_find_encoder(AV_CODEC_ID_H264);
    }
    if (encoder == nullptr) {
        std::fprintf(stderr, "[H264Encoder] H.264 encoder (libx264) not found\n");
        return false;
    }

    codec_ctx_ = avcodec_alloc_context3(encoder);
    if (codec_ctx_ == nullptr) {
        return false;
    }

    codec_ctx_->width = cfg_.width;
    codec_ctx_->height = cfg_.height;
    codec_ctx_->time_base = AVRational{1, cfg_.fps};
    codec_ctx_->framerate = AVRational{cfg_.fps, 1};
    codec_ctx_->pix_fmt = AV_PIX_FMT_YUV420P;
    codec_ctx_->bit_rate = cfg_.bit_rate;

    // 关键约束 1：每 1 秒强制 1 个 IDR，便于环形缓冲在 5 秒边界附近精确对齐切片
    codec_ctx_->gop_size = cfg_.gop_size;
    // 关键约束 2：禁用 B 帧，确保编码输出 PTS == DTS 单调递增，大幅简化无损复用
    codec_ctx_->max_b_frames = cfg_.max_b_frames;
    codec_ctx_->thread_count = cfg_.thread_count;

    // 关键约束 3：开启 GLOBAL_HEADER，将 SPS/PPS 写入 extradata 供 MP4/RTSP 复用器拷贝
    if (cfg_.global_header) {
        codec_ctx_->flags |= AV_CODEC_FLAG_GLOBAL_HEADER;
    }

    if (codec_ctx_->priv_data != nullptr) {
        av_opt_set(codec_ctx_->priv_data, "preset", cfg_.preset.c_str(), 0);
        av_opt_set(codec_ctx_->priv_data, "tune", cfg_.tune.c_str(), 0);
        // 锁定固定间隔插入 IDR，防止动态场景切换打乱 1 秒关键帧节奏
        av_opt_set(codec_ctx_->priv_data, "x264-params", "scenecut=0", 0);
    }

    int ret = avcodec_open2(codec_ctx_, encoder, nullptr);
    if (ret < 0) {
        std::fprintf(stderr, "[H264Encoder] avcodec_open2 failed: %s\n",
                     av_err_string(ret).c_str());
        close();
        return false;
    }

    yuv_frame_ = av_frame_alloc();
    pkt_ = av_packet_alloc();
    if (yuv_frame_ == nullptr || pkt_ == nullptr) {
        close();
        return false;
    }

    yuv_frame_->format = AV_PIX_FMT_YUV420P;
    yuv_frame_->width = cfg_.width;
    yuv_frame_->height = cfg_.height;
    ret = av_frame_get_buffer(yuv_frame_, 32);
    if (ret < 0) {
        std::fprintf(stderr, "[H264Encoder] av_frame_get_buffer failed: %s\n",
                     av_err_string(ret).c_str());
        close();
        return false;
    }

    sws_ctx_ = sws_getContext(cfg_.width,
                              cfg_.height,
                              AV_PIX_FMT_BGR24,
                              cfg_.width,
                              cfg_.height,
                              AV_PIX_FMT_YUV420P,
                              SWS_BILINEAR,
                              nullptr,
                              nullptr,
                              nullptr);
    if (sws_ctx_ == nullptr) {
        std::fprintf(stderr, "[H264Encoder] sws_getContext failed\n");
        close();
        return false;
    }

    return true;
}

// ======================== 🟢 BGR24 -> YUV420P 转换与异步收包样板（可直接复制） ========================

bool H264Encoder::encode_bgr24(const uint8_t* bgr_data,
                               int width,
                               int height,
                               int64_t pts,
                               const PacketCallback& on_packet) {
    if (codec_ctx_ == nullptr || yuv_frame_ == nullptr || sws_ctx_ == nullptr ||
        bgr_data == nullptr || width != cfg_.width || height != cfg_.height) {
        return false;
    }

    int ret = av_frame_make_writable(yuv_frame_);
    if (ret < 0) {
        std::fprintf(stderr, "[H264Encoder] av_frame_make_writable failed: %s\n",
                     av_err_string(ret).c_str());
        return false;
    }

    const uint8_t* src_data[4] = {bgr_data, nullptr, nullptr, nullptr};
    const int src_linesize[4] = {width * 3, 0, 0, 0};

    const int scaled_h = sws_scale(sws_ctx_,
                                   src_data,
                                   src_linesize,
                                   0,
                                   height,
                                   yuv_frame_->data,
                                   yuv_frame_->linesize);
    if (scaled_h != height) {
        return false;
    }

    yuv_frame_->pts = pts;

    ret = avcodec_send_frame(codec_ctx_, yuv_frame_);
    if (ret < 0) {
        std::fprintf(stderr, "[H264Encoder] avcodec_send_frame failed: %s\n",
                     av_err_string(ret).c_str());
        return false;
    }

    return drain_packets(on_packet);
}

bool H264Encoder::flush(const PacketCallback& on_packet) {
    if (codec_ctx_ == nullptr) {
        return false;
    }
    const int ret = avcodec_send_frame(codec_ctx_, nullptr);
    if (ret < 0 && ret != AVERROR_EOF) {
        return false;
    }
    return drain_packets(on_packet);
}

bool H264Encoder::drain_packets(const PacketCallback& on_packet) {
    while (true) {
        const int ret = avcodec_receive_packet(codec_ctx_, pkt_);
        if (ret == AVERROR(EAGAIN) || ret == AVERROR_EOF) {
            return true;
        }
        if (ret < 0) {
            std::fprintf(stderr, "[H264Encoder] avcodec_receive_packet failed: %s\n",
                         av_err_string(ret).c_str());
            return false;
        }

        if (on_packet) {
            on_packet(pkt_);
        }
        av_packet_unref(pkt_);
    }
}

}  // namespace zeroflow::nodes