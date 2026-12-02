#pragma once

#include <cstdint>
#include <memory>
#include <string>

#include "video_source_backend.hpp"

struct AVCodecContext;
struct AVFormatContext;
struct AVFrame;
struct AVPacket;

namespace zeroflow::nodes {

// 🟡 FFmpeg C 资源 RAII 自定义删除器（保证异常路径与退出路径零泄漏）
struct AvFormatDeleter {
    void operator()(AVFormatContext* ctx) const noexcept;
};
struct AvCodecContextDeleter {
    void operator()(AVCodecContext* ctx) const noexcept;
};
struct AvPacketDeleter {
    void operator()(AVPacket* pkt) const noexcept;
};
struct AvFrameDeleter {
    void operator()(AVFrame* frame) const noexcept;
};

class FfmpegFileBackend final : public IVideoSourceBackend {
public:
    FfmpegFileBackend() = default;
    ~FfmpegFileBackend() override;

    FfmpegFileBackend(const FfmpegFileBackend&) = delete;
    FfmpegFileBackend& operator=(const FfmpegFileBackend&) = delete;

    [[nodiscard]] bool open(const std::string& uri) override;
    void close() noexcept override;

    [[nodiscard]] bool read_next_frame(const AVFrame*& out_frame) override;

    [[nodiscard]] VideoSourceInfo info() const noexcept override { return info_; }
    [[nodiscard]] uint64_t loop_count() const noexcept override { return loop_count_; }

private:
    [[nodiscard]] bool rewind_to_start() noexcept;

    std::unique_ptr<AVFormatContext, AvFormatDeleter> fmt_ctx_;
    std::unique_ptr<AVCodecContext, AvCodecContextDeleter> codec_ctx_;
    std::unique_ptr<AVPacket, AvPacketDeleter> pkt_;
    std::unique_ptr<AVFrame, AvFrameDeleter> frame_;

    int video_stream_idx_{-1};
    bool draining_{false};
    VideoSourceInfo info_{};
    uint64_t loop_count_{0};
};

}  // namespace zeroflow::nodes