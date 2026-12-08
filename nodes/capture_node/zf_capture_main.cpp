#include <cinttypes>
#include <csignal>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <exception>
#include <string>

#include "ffmpeg_file_backend.hpp"
#include "frame_pacer.hpp"
#include "sws_bgr_converter.hpp"
#include "zeroflow/common/clock.hpp"
#include "zeroflow/core/node_cli.hpp"
#include "zeroflow/core/operator_node.hpp"
#include "zeroflow/ipc/shm_arena.hpp"
#include "zeroflow/ipc/slot_descriptor.hpp"
#include "zeroflow/ipc/uds_channel.hpp"

using namespace zeroflow::core;
using namespace zeroflow::ipc;
using namespace zeroflow::nodes;

namespace {

volatile std::sig_atomic_t g_stop_requested = 0;

void handle_signal(int /*sig*/) {
    g_stop_requested = 1;
}

}  // namespace

int main(int argc, char* argv[]) {
    auto cli = parse_node_cli_args(argc, argv);
    if (!cli.ok) {
        std::fprintf(stderr, "[zf_capture_node] %s\n", cli.error_msg.c_str());
        return 1;
    }
    if (cli.runtime.outputs.empty()) {
        std::fprintf(stderr, "[zf_capture_node] Missing output port configuration\n");
        return 1;
    }

    std::string input_uri = "assets/test_1080p30.mp4";
    double target_fps = 30.0;
    uint32_t max_inflight = 0;  // 0: 允许填满池验证 Drop-Newest；>0: 按单订阅者配额隔离

    try {
        if (auto it = cli.params.find("input"); it != cli.params.end()) {
            input_uri = it->second;
        }
        if (auto it = cli.params.find("fps"); it != cli.params.end()) {
            target_fps = std::stod(it->second);
        }
        if (auto it = cli.params.find("max_inflight"); it != cli.params.end()) {
            max_inflight = static_cast<uint32_t>(std::stoul(it->second));
        }
    } catch (const std::exception& ex) {
        std::fprintf(stderr, "[zf_capture_node] Invalid parameter format: %s\n", ex.what());
        return 1;
    }

    if (target_fps <= 0.0) {
        std::fprintf(stderr, "[zf_capture_node] Invalid fps=%.2f (must be > 0)\n", target_fps);
        return 1;
    }

    std::signal(SIGINT, handle_signal);
    std::signal(SIGTERM, handle_signal);

    // 1. 接入 Coordinator 创建的共享内存池并绑定输出 UDS 端口
    PosixShmArena arena(cli.runtime.pool_name, ArenaRole::kProducer);
    if (!arena.init()) {
        std::fprintf(stderr, "[%s] Failed to init ShmArena '%s'\n",
                     cli.runtime.node_id.c_str(), cli.runtime.pool_name.c_str());
        return 2;
    }

    const OutputEndpointSpec& out_spec = cli.runtime.outputs[0];
    const uint64_t source_port_key = port_key_for_socket_path(out_spec.socket_path);
    UdsPublisherPort pub(out_spec.socket_path);
    if (!pub.bind_and_listen()) {
        std::fprintf(stderr, "[%s] Failed to bind UDS '%s'\n",
                     cli.runtime.node_id.c_str(), out_spec.socket_path.c_str());
        return 3;
    }

    // 2. 打开 FFmpeg 本地 MP4 循环解码后端
    FfmpegFileBackend backend;
    if (!backend.open(input_uri)) {
        return 4;
    }

    const auto info = backend.info();
    std::printf("[%s] Ready | input='%s' (%dx%d) | target=%.2f fps | max_inflight=%u | pool=%u slots\n",
                cli.runtime.node_id.c_str(),
                input_uri.c_str(),
                info.width,
                info.height,
                target_fps,
                max_inflight,
                arena.slot_count());
    std::fflush(stdout);

    SwsBgrConverter converter;
    FramePacer pacer(target_fps);

    uint64_t frame_seq = 0;
    uint64_t published_frames = 0;
    uint64_t dropped_frames = 0;
    uint64_t no_sub_skips = 0;
    uint64_t window_ticks = 0;
    uint64_t window_start_ns = zeroflow::common::now_monotonic_ns();

    while (!g_stop_requested) {
        const AVFrame* frame = nullptr;
        if (!backend.read_next_frame(frame) || frame == nullptr) {
            std::fprintf(stderr, "[%s] Failed to decode next frame\n",
                         cli.runtime.node_id.c_str());
            break;
        }
        ++window_ticks;

        // 筛选当前在线订阅者（启动窗口或下游重启瞬间无订阅者时，跳过转换节省 CPU）
        uint32_t target_mask = pub.active_subscriber_mask() & out_spec.subscriber_mask;
        if (target_mask == 0) {
            ++no_sub_skips;
        } else {
            if (max_inflight > 0) {
                uint32_t scan = target_mask;
                while (scan != 0) {
                    const uint32_t sub_id = static_cast<uint32_t>(__builtin_ctz(scan));
                    if (arena.count_inflight_slots(sub_id) >= max_inflight) {
                        target_mask &= ~(1u << sub_id);
                    }
                    scan &= (scan - 1u);
                }
            }

            if (target_mask == 0) {
                ++dropped_frames;
            } else {
                auto slot = arena.allocate_slot();
                if (!slot.has_value()) {
                    ++dropped_frames;
                } else {
                    uint32_t payload_bytes = 0;
                    const bool conv_ok = converter.convert_to_bgr24(
                        frame, slot->data, slot->capacity, payload_bytes);
                    if (!conv_ok) {
                        // 转换失败或槽位容量不足：以 mask=0 立即归还槽位，防止卡死在 kWriting
                        (void)arena.commit_slot(
                            slot->slot_index, 0, 0, 0, 0, 0, 0, PixelFormat::kBgr24, source_port_key);
                        ++dropped_frames;
                    } else {
                        ++frame_seq;
                        auto desc = arena.commit_slot(
                            slot->slot_index,
                            payload_bytes,
                            target_mask,
                            frame_seq,
                            zeroflow::common::now_monotonic_us(),
                            static_cast<uint16_t>(frame->width),
                            static_cast<uint16_t>(frame->height),
                            PixelFormat::kBgr24,
                            source_port_key);

                        if (desc.has_value()) {
                            const BroadcastReport rep = pub.broadcast_to_mask(*desc, target_mask);
                            uint32_t failed = rep.failed_mask;
                            while (failed != 0) {
                                const uint32_t sub_id = static_cast<uint32_t>(__builtin_ctz(failed));
                                (void)arena.release_slot(desc->slot_index, sub_id, desc->generation);
                                failed &= (failed - 1u);
                            }
                            if (rep.delivered_count > 0) {
                                ++published_frames;
                            } else {
                                ++dropped_frames;
                            }
                        }
                    }
                }
            }
        }

        // 绝对时间节拍器：无论本帧发布还是背压丢弃，采集节奏恒定锁定 30 FPS
        pacer.wait_next_tick();

        // 每秒输出遥测：actual_fps | published | dropped | drop_rate | pool_free
        const uint64_t now_ns = zeroflow::common::now_monotonic_ns();
        if (now_ns - window_start_ns >= 1000000000ULL) {
            const double sec = static_cast<double>(now_ns - window_start_ns) / 1e9;
            const double actual_fps = static_cast<double>(window_ticks) / sec;
            const uint64_t total_attempts = published_frames + dropped_frames;
            const double drop_rate =
                (total_attempts > 0)
                    ? (100.0 * static_cast<double>(dropped_frames) / static_cast<double>(total_attempts))
                    : 0.0;

            std::printf("[%s] actual_fps=%5.2f | published=%" PRIu64 " | dropped=%" PRIu64
                        " | drop_rate=%5.2f%% | pool_free=%2u/%u | loops=%" PRIu64 "\n",
                        cli.runtime.node_id.c_str(),
                        actual_fps,
                        published_frames,
                        dropped_frames,
                        drop_rate,
                        arena.count_free_slots(),
                        arena.slot_count(),
                        backend.loop_count());
            std::fflush(stdout);

            window_ticks = 0;
            window_start_ns = now_ns;
        }
    }

    pub.close_all();
    std::printf("[%s] Stopped | published=%" PRIu64 " | dropped=%" PRIu64
                " | no_sub_skips=%" PRIu64 " | pool_free=%u/%u\n",
                cli.runtime.node_id.c_str(),
                published_frames,
                dropped_frames,
                no_sub_skips,
                arena.count_free_slots(),
                arena.slot_count());
    return 0;
}
