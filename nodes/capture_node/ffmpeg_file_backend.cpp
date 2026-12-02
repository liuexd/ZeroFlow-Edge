#include "ffmpeg_file_backend.hpp"

extern "C" {
#include <libavcodec/avcodec.h>
#include <libavformat/avformat.h>
#include <libavutil/error.h>
#include <libavutil/frame.h>
}

#include <cstdio>

namespace zeroflow::nodes {
namespace {

// 避免 C++ 下直接调用 FFmpeg 的 C99 宏 av_err2str 导致 -Wpedantic 编译失败
std::string av_err_string(int errnum) {
    char buf[AV_ERROR_MAX_STRING_SIZE]{};
    av_strerror(errnum, buf, sizeof(buf));
    return std::string(buf);
}

}  // namespace



void AvFormatDeleter::operator()(AVFormatContext* ctx) const noexcept {
    if (ctx != nullptr) {
        avformat_close_input(&ctx);
    }
}

void AvCodecContextDeleter::operator()(AVCodecContext* ctx) const noexcept {
    if (ctx != nullptr) {
        avcodec_free_context(&ctx);
    }
}

void AvPacketDeleter::operator()(AVPacket* pkt) const noexcept {
    if (pkt != nullptr) {
        av_packet_free(&pkt);
    }
}

void AvFrameDeleter::operator()(AVFrame* frame) const noexcept {
    if (frame != nullptr) {
        av_frame_free(&frame);
    }
}

FfmpegFileBackend::~FfmpegFileBackend() {
    close();
}



bool FfmpegFileBackend::open(const std::string& uri) {
    close();

    AVFormatContext* raw_fmt = nullptr;
    int ret = avformat_open_input(&raw_fmt, uri.c_str(), nullptr, nullptr);
    if (ret < 0) {
        std::fprintf(stderr, "[FfmpegFileBackend] avformat_open_input('%s') failed: %s\n",
                     uri.c_str(), av_err_string(ret).c_str());
        return false;
    }
    fmt_ctx_.reset(raw_fmt);

    ret = avformat_find_stream_info(fmt_ctx_.get(), nullptr);
    if (ret < 0) {
        std::fprintf(stderr, "[FfmpegFileBackend] avformat_find_stream_info failed: %s\n",
                     av_err_string(ret).c_str());
        close();
        return false;
    }

    video_stream_idx_ = av_find_best_stream(
        fmt_ctx_.get(), AVMEDIA_TYPE_VIDEO, -1, -1, nullptr, 0);
    if (video_stream_idx_ < 0) {
        std::fprintf(stderr, "[FfmpegFileBackend] No video stream found in '%s'\n",
                     uri.c_str());
        close();
        return false;
    }

    AVStream* stream = fmt_ctx_->streams[video_stream_idx_];
    const AVCodec* decoder = avcodec_find_decoder(stream->codecpar->codec_id);
    if (decoder == nullptr) {
        std::fprintf(stderr, "[FfmpegFileBackend] Unsupported video codec id=%d\n",
                     static_cast<int>(stream->codecpar->codec_id));
        close();
        return false;
    }

    codec_ctx_.reset(avcodec_alloc_context3(decoder));
    if (!codec_ctx_) {
        close();
        return false;
    }

    ret = avcodec_parameters_to_context(codec_ctx_.get(), stream->codecpar);
    if (ret < 0) {
        std::fprintf(stderr, "[FfmpegFileBackend] avcodec_parameters_to_context failed: %s\n",
                     av_err_string(ret).c_str());
        close();
        return false;
    }

    // 边缘软解开启适量帧级多线程，兼顾延迟与 CPU 负载均衡
    codec_ctx_->thread_count = 2;

    ret = avcodec_open2(codec_ctx_.get(), decoder, nullptr);
    if (ret < 0) {
        std::fprintf(stderr, "[FfmpegFileBackend] avcodec_open2 failed: %s\n",
                     av_err_string(ret).c_str());
        close();
        return false;
    }

    pkt_.reset(av_packet_alloc());
    frame_.reset(av_frame_alloc());
    if (!pkt_ || !frame_) {
        close();
        return false;
    }

    const AVRational fps_q =
        (stream->avg_frame_rate.num > 0 && stream->avg_frame_rate.den > 0)
            ? stream->avg_frame_rate
            : stream->r_frame_rate;
    const double fps =
        (fps_q.num > 0 && fps_q.den > 0) ? av_q2d(fps_q) : 30.0;

    info_.width = codec_ctx_->width;
    info_.height = codec_ctx_->height;
    info_.pix_fmt = static_cast<int>(codec_ctx_->pix_fmt);
    info_.nominal_fps = fps;
    draining_ = false;
    loop_count_ = 0;
    return true;
}

void FfmpegFileBackend::close() noexcept {
    frame_.reset();
    pkt_.reset();
    codec_ctx_.reset();
    fmt_ctx_.reset();
    video_stream_idx_ = -1;
    draining_ = false;
    info_ = {};
}



bool FfmpegFileBackend::rewind_to_start() noexcept {
    if (!fmt_ctx_ || !codec_ctx_) {
        return false;
    }

    // 1. 先清空解码器内部参考帧缓冲，避免 Seek 后残帧与新 GOP 串帧花屏
    avcodec_flush_buffers(codec_ctx_.get());

    // 2. 将视频流回退到文件起始关键帧
    const int ret = av_seek_frame(
        fmt_ctx_.get(), video_stream_idx_, 0, AVSEEK_FLAG_BACKWARD);
    if (ret < 0) {
        std::fprintf(stderr, "[FfmpegFileBackend] av_seek_frame(0) failed: %s\n",
                     av_err_string(ret).c_str());
        return false;
    }

    draining_ = false;
    ++loop_count_;
    return true;
}

bool FfmpegFileBackend::read_next_frame(const AVFrame*& out_frame) {
    out_frame = nullptr;
    if (!fmt_ctx_ || !codec_ctx_ || !pkt_ || !frame_) {
        return false;
    }

    // 防止空文件或损坏视频触发死循环
    int rewind_attempts = 0;

    while (true) {
        // 步骤 1：优先排空解码器内部已就绪的帧（N:M 异步关系：1 个 packet 可能产出多帧）
        int ret = avcodec_receive_frame(codec_ctx_.get(), frame_.get());
        if (ret == 0) {
            out_frame = frame_.get();
            return true;
        }
        if (ret == AVERROR_EOF) {
            // 解码器尾帧已全部吐净：执行 flush + seek(0) 开始下一轮无缝循环
            if (++rewind_attempts > 2 || !rewind_to_start()) {
                return false;
            }
            continue;
        }
        if (ret != AVERROR(EAGAIN)) {
            std::fprintf(stderr, "[FfmpegFileBackend] avcodec_receive_frame failed: %s\n",
                         av_err_string(ret).c_str());
            return false;
        }

        // 若正处于排空阶段却收到 EAGAIN，说明已无更多帧可吐，复位重头开始
        if (draining_) {
            if (++rewind_attempts > 2 || !rewind_to_start()) {
                return false;
            }
            continue;
        }

        // 步骤 2：从容器读取下一个压缩包，过滤非目标视频流
        ret = av_read_frame(fmt_ctx_.get(), pkt_.get());
        if (ret == AVERROR_EOF) {
            // 到达文件末尾：发送空包 nullptr 通知解码器吐出残留缓冲帧
            draining_ = true;
            const int flush_ret = avcodec_send_packet(codec_ctx_.get(), nullptr);
            if (flush_ret < 0 && flush_ret != AVERROR_EOF) {
                std::fprintf(stderr, "[FfmpegFileBackend] drain send_packet(nullptr) failed: %s\n",
                             av_err_string(flush_ret).c_str());
                return false;
            }
            continue;
        }
        if (ret < 0) {
            std::fprintf(stderr, "[FfmpegFileBackend] av_read_frame failed: %s\n",
                         av_err_string(ret).c_str());
            return false;
        }

        if (pkt_->stream_index != video_stream_idx_) {
            av_packet_unref(pkt_.get());
            continue;
        }

        // 步骤 3：送入解码器并立即释放压缩包引用计数
        ret = avcodec_send_packet(codec_ctx_.get(), pkt_.get());
        av_packet_unref(pkt_.get());
        if (ret < 0 && ret != AVERROR(EAGAIN)) {
            std::fprintf(stderr, "[FfmpegFileBackend] avcodec_send_packet failed: %s\n",
                         av_err_string(ret).c_str());
            return false;
        }
    }
}

}  // namespace zeroflow::nodes