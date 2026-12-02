#pragma once

#include <cstdint>
#include <string>

struct AVFrame;

namespace zeroflow::nodes {

struct VideoSourceInfo {
    int width{0};
    int height{0};
    int pix_fmt{-1};
    double nominal_fps{30.0};
};

// 视频采集后端抽象接口（返回的 const AVFrame* 有效期持续至下一次 read_next_frame 调用）
class IVideoSourceBackend {
public:
    virtual ~IVideoSourceBackend() = default;

    [[nodiscard]] virtual bool open(const std::string& uri) = 0;
    virtual void close() noexcept = 0;

    // 读取并解码下一帧；内部自动处理文件 EOF 无缝循环
    [[nodiscard]] virtual bool read_next_frame(const AVFrame*& out_frame) = 0;

    [[nodiscard]] virtual VideoSourceInfo info() const noexcept = 0;
    [[nodiscard]] virtual uint64_t loop_count() const noexcept = 0;
};

}  // namespace zeroflow::nodes