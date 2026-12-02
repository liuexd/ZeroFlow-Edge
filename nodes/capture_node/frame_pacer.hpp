#pragma once

#include <asm-generic/errno-base.h>
#include <bits/types/struct_timespec.h>
#include <cerrno>
#include <cstdint>
#include <ctime>

#include "zeroflow/common/clock.hpp"

namespace zeroflow::nodes {

class FramePacer {
    public:
    explicit FramePacer(double target_fps) noexcept
        : interval_ns_(target_fps > 0.0
                            ? static_cast<uint64_t>(1000000000.0/ target_fps)
                            : 33333333ULL) {}
    void reset() noexcept {next_deadline_ns_ = 0; }

    // 在每帧解码/发布完成后调用：等待至下一个绝对时间点
    void wait_next_tick() noexcept {
        const uint64_t now_ns =common::now_monotonic_ns();
        if(next_deadline_ns_ == 0) {
            next_deadline_ns_ = now_ns + interval_ns_;
        }

        // 若当前已落后超过截止时间，重置节拍基准，防止后续连续“追帧暴走”
        if(now_ns >= next_deadline_ns_) {
            next_deadline_ns_ = now_ns + interval_ns_;
            ++catchup_resets_;
            return;
        }

        struct timespec ts {};
        ts.tv_sec = static_cast<time_t>(next_deadline_ns_ / 1000000000ULL);
        ts.tv_nsec = static_cast<long>(next_deadline_ns_ % 1000000000ULL);

        // 注意：clock_nanosleep 直接返回错误码（如 EINTR），而不是返回 -1 置 errno
        int rc = 0;
        do {
            rc = ::clock_nanosleep(CLOCK_MONOTONIC, TIMER_ABSTIME, &ts, nullptr);
        } while (rc == EINTR);

        next_deadline_ns_ += interval_ns_;
    }

    [[nodiscard]] uint64_t interval_ns() const noexcept { return interval_ns_; }
    [[nodiscard]] uint64_t catchup_resets() const noexcept { return catchup_resets_; }
 

private:
    uint64_t interval_ns_{33333333ULL};
    uint64_t next_deadline_ns_{0};
    uint64_t catchup_resets_{0};
};

}