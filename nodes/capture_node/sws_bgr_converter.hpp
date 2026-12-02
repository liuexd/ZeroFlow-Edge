#pragma once

#include <cstddef>
#include <cstdint>

extern "C" {
#include <libavutil/frame.h>
#include <libavutil/pixfmt.h>
#include <libswscale/swscale.h>
}

namespace zeroflow::nodes {

// 🟡 SwsContext RAII 封装：将解码后的 YUV AVFrame 直接转换写入共享内存 BGR24 槽位
class SwsBgrConverter {
public:
    SwsBgrConverter() = default;
    ~SwsBgrConverter() { reset(); }

    SwsBgrConverter(const SwsBgrConverter&) = delete;
    SwsBgrConverter& operator=(const SwsBgrConverter&) = delete;

    void reset() noexcept {
        if (ctx_ != nullptr) {
            sws_freeContext(ctx_);
            ctx_ = nullptr;
        }
    }

    // 零中间拷贝：dst_bgr 直接指向 /dev/shm 槽位裸指针，输出紧凑 BGR24（linesize = width * 3）
    [[nodiscard]] bool convert_to_bgr24(const AVFrame* src_frame,
                                        uint8_t* dst_bgr,
                                        std::size_t dst_capacity,
                                        uint32_t& out_payload_bytes) noexcept {
        if (src_frame == nullptr || dst_bgr == nullptr ||
            src_frame->width <= 0 || src_frame->height <= 0 ||
            src_frame->format < 0) {
            return false;
        }

        const int w = src_frame->width;
        const int h = src_frame->height;
        const std::size_t required_bytes =
            static_cast<std::size_t>(w) * static_cast<std::size_t>(h) * 3u;
        if (dst_capacity < required_bytes) {
            return false;
        }

        ctx_ = sws_getCachedContext(ctx_,
                                    w,
                                    h,
                                    static_cast<AVPixelFormat>(src_frame->format),
                                    w,
                                    h,
                                    AV_PIX_FMT_BGR24,
                                    SWS_BILINEAR,
                                    nullptr,
                                    nullptr,
                                    nullptr);
        if (ctx_ == nullptr) {
            return false;
        }

        uint8_t* dst_data[4] = {dst_bgr, nullptr, nullptr, nullptr};
        int dst_linesize[4] = {w * 3, 0, 0, 0};  // 1080p 严格紧缩为 5760 字节/行

        const int out_h = sws_scale(ctx_,
                                    src_frame->data,
                                    src_frame->linesize,
                                    0,
                                    h,
                                    dst_data,
                                    dst_linesize);
        if (out_h != h) {
            return false;
        }

        out_payload_bytes = static_cast<uint32_t>(required_bytes);
        return true;
    }

private:
    SwsContext* ctx_{nullptr};
};

}  // namespace zeroflow::nodes