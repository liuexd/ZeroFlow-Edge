#include <cinttypes>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <iostream>
#include <string>

#include "ffmpeg_file_backend.hpp"
#include "frame_pacer.hpp"
#include "zeroflow/common/clock.hpp"

extern "C" {
#include <libavutil/frame.h>
}

namespace {

volatile std::sig_atomic_t g_stop_requested = 0;

void handle_signal(int /*sig*/) {
    g_stop_requested = 1;
}

}  // namespace

int main(int argc, char* argv[]) {
    std::string input_uri = "assets/test_1080p30.mp4";
    double target_fps = 30.0;
    uint32_t duration_sec = 0;  // 0 表示持续运行直至 Ctrl+C

    for (int i = 1; i < argc; ++i) {
        const std::string arg = argv[i];
        if ((arg == "--input" || arg == "-i") && i + 1 < argc) {
            input_uri = argv[++i];
        } else if (arg == "--fps" && i + 1 < argc) {
            target_fps = std::stod(argv[++i]);
        } else if (arg == "--duration-sec" && i + 1 < argc) {
            duration_sec = static_cast<uint32_t>(std::stoul(argv[++i]));
        } else {
            std::cerr << "Usage: " << argv[0]
                      << " [--input assets/test_1080p30.mp4] [--fps 30] [--duration-sec 60]\n";
            return 1;
        }
    }

    std::signal(SIGINT, handle_signal);
    std::signal(SIGTERM, handle_signal);

    zeroflow::nodes::FfmpegFileBackend backend;
    if (!backend.open(input_uri)) {
        return 2;
    }

    const auto info = backend.info();
    std::printf("[CaptureNode] Opened '%s' | %dx%d | nominal=%.2f fps | target=%.2f fps\n",
                input_uri.c_str(), info.width, info.height, info.nominal_fps, target_fps);
    std::fflush(stdout);

    zeroflow::nodes::FramePacer pacer(target_fps);

    const uint64_t start_ns = zeroflow::common::now_monotonic_ns();
    const uint64_t end_ns =
        (duration_sec > 0) ? (start_ns + static_cast<uint64_t>(duration_sec) * 1000000000ULL) : 0;

    uint64_t total_frames = 0;
    uint64_t window_frames = 0;
    uint64_t window_decode_ns = 0;
    uint64_t window_start_ns = start_ns;

    while (!g_stop_requested) {
        const uint64_t dec_begin = zeroflow::common::now_monotonic_ns();
        const AVFrame* frame = nullptr;
        if (!backend.read_next_frame(frame) || frame == nullptr) {
            std::fprintf(stderr, "[CaptureNode] Failed to decode next frame\n");
            return 3;
        }
        const uint64_t dec_end = zeroflow::common::now_monotonic_ns();

        ++total_frames;
        ++window_frames;
        window_decode_ns += (dec_end - dec_begin);

        // Day 11 将在此处调用 allocate_slot() + sws_scale 直写共享内存 + commit_slot()

        // 绝对时间精准控速
        pacer.wait_next_tick();

        const uint64_t now_ns = zeroflow::common::now_monotonic_ns();
        if (now_ns - window_start_ns >= 1000000000ULL) {
            const double sec = static_cast<double>(now_ns - window_start_ns) / 1e9;
            const double actual_fps = static_cast<double>(window_frames) / sec;
            const double avg_dec_ms =
                (window_frames > 0)
                    ? (static_cast<double>(window_decode_ns) / static_cast<double>(window_frames) / 1e6)
                    : 0.0;
            std::printf("[CaptureNode] fps=%5.2f | frames=%" PRIu64 " | loops=%" PRIu64
                        " | decode_avg=%5.2f ms | pacer_resets=%" PRIu64 " | %dx%d\n",
                        actual_fps,
                        total_frames,
                        backend.loop_count(),
                        avg_dec_ms,
                        pacer.catchup_resets(),
                        frame->width,
                        frame->height);
            std::fflush(stdout);

            window_frames = 0;
            window_decode_ns = 0;
            window_start_ns = now_ns;
        }

        if (end_ns > 0 && now_ns >= end_ns) {
            break;
        }
    }

    const double elapsed_sec =
        static_cast<double>(zeroflow::common::now_monotonic_ns() - start_ns) / 1e9;
    const double overall_fps =
        (elapsed_sec > 0.0) ? (static_cast<double>(total_frames) / elapsed_sec) : 0.0;
    std::printf("[CaptureNode] Stopped | elapsed=%.2fs | total_frames=%" PRIu64
                " | overall_fps=%.2f | loops=%" PRIu64 " | pacer_resets=%" PRIu64 "\n",
                elapsed_sec,
                total_frames,
                overall_fps,
                backend.loop_count(),
                pacer.catchup_resets());
    return 0;
}