#include <cinttypes>
#include <cmath>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <exception>
#include <filesystem>
#include <string>

#include "encoded_ring_buffer.hpp"
#include "h264_encoder.hpp"
#include "mp4_event_muxer.hpp"
#include "rtsp_pusher.hpp"
#include "zeroflow/common/clock.hpp"
#include "zeroflow/core/node_cli.hpp"
#include "zeroflow/core/operator_node.hpp"

using namespace zeroflow::core;
using namespace zeroflow::ipc;
using namespace zeroflow::nodes;

namespace {

volatile std::sig_atomic_t g_event_trigger = 0;

void handle_usr1_trigger(int /*sig*/) {
    g_event_trigger = 1;
}

struct StreamRecordParams {
    int fps{30};
    int64_t bit_rate{4000000};
    int thread_count{4};
    double pre_sec{5.0};
    double post_sec{5.0};
    double auto_trigger_sec{0.0};  // >0 时运行满该秒数自动触发一次事件录像
    std::string record_dir{"records"};
    std::string rtsp_url;
    uint32_t rtsp_timeout_ms{1500};
};

std::size_t compute_ring_capacity(const StreamRecordParams& p) noexcept {
    const int safe_fps = p.fps > 0 ? p.fps : 30;
    const double safe_pre = p.pre_sec >= 0.0 ? p.pre_sec : 0.0;
    const double raw = std::ceil(static_cast<double>(safe_fps) * (safe_pre + 2.0));
    return (raw >= 1.0) ? static_cast<std::size_t>(raw) : 1u;
}

class StreamRecordNode final : public OperatorNode {
public:
    StreamRecordNode(NodeRuntimeConfig cfg, StreamRecordParams params)
        : OperatorNode(std::move(cfg)),
          params_(std::move(params)),
          ring_(compute_ring_capacity(params_),
                AVRational{1, params_.fps > 0 ? params_.fps : 30}) {}

protected:
    void on_input(const std::string& /*local_port*/,
                  const SlotDescriptor& desc,
                  ReadOnlySlot slot) override {
        const PixelFormat fmt = unpack_pixel_format(desc.height_and_fmt);
        if (fmt != PixelFormat::kBgr24) {
            return;
        }
        const uint32_t width = desc.width;
        const uint32_t desc_height = unpack_height(desc.height_and_fmt);
        const std::size_t row_bytes = static_cast<std::size_t>(width) * 3u;
        if (width == 0 || row_bytes == 0 || (slot.size() % row_bytes) != 0) {
            return;
        }
        const uint32_t height = static_cast<uint32_t>(slot.size() / row_bytes);
        if (desc_height != 0 && (height & 0x0FFFu) != desc_height) {
            return;
        }

        if (!encoder_ready_) {
            if (!lazy_init_pipeline(static_cast<int>(width), static_cast<int>(height))) {
                return;
            }
            first_frame_ns_ = zeroflow::common::now_monotonic_ns();
            window_start_ns_ = first_frame_ns_;
        }

        const int64_t pts = next_pts_++;
        if (!encoder_.encode_bgr24(slot.data(),
                                   static_cast<int>(width),
                                   static_cast<int>(height),
                                   pts,
                                   [this](const AVPacket* pkt) { on_encoded_packet(pkt); })) {
            std::fprintf(stderr, "[%s] encode_bgr24 failed at pts=%" PRId64 "\n",
                         config().node_id.c_str(), pts);
            return;
        }

        ++total_frames_;
        ++window_frames_;

        // 定时自动触发检查（仅触发一次）
        const uint64_t now_ns = zeroflow::common::now_monotonic_ns();
        if (!auto_triggered_ && params_.auto_trigger_sec > 0.0 && first_frame_ns_ > 0) {
            const double elapsed_sec = static_cast<double>(now_ns - first_frame_ns_) / 1e9;
            if (elapsed_sec >= params_.auto_trigger_sec) {
                auto_triggered_ = true;
                g_event_trigger = 1;
                std::printf("[%s] Auto-triggering event recording at t=%.2fs\n",
                            config().node_id.c_str(), elapsed_sec);
                std::fflush(stdout);
            }
        }

        if (now_ns - window_start_ns_ >= 1000000000ULL) {
            const double sec = static_cast<double>(now_ns - window_start_ns_) / 1e9;
            std::printf("[%s] enc_fps=%5.2f | frames=%" PRIu64 " | ring=%zu pkts (%.2f MB)"
                        " | rec=%s (saved=%u) | rtsp=%s (sent=%" PRIu64 ", drop=%" PRIu64 ", reconn=%" PRIu64 ")\n",
                        config().node_id.c_str(),
                        static_cast<double>(window_frames_) / sec,
                        total_frames_,
                        ring_.size(),
                        static_cast<double>(ring_.total_bytes()) / (1024.0 * 1024.0),
                        recording_active_ ? "ON" : "IDLE",
                        saved_events_,
                        rtsp_enabled_ ? (rtsp_pusher_.is_connected() ? "UP" : "DOWN") : "OFF",
                        rtsp_pusher_.sent_packets(),
                        rtsp_pusher_.dropped_packets(),
                        rtsp_pusher_.reconnect_count());
            std::fflush(stdout);
            window_frames_ = 0;
            window_start_ns_ = now_ns;
        }
    }

    void on_shutdown() override {
        if (encoder_ready_) {
            (void)encoder_.flush([this](const AVPacket* pkt) { on_encoded_packet(pkt); });
        }
        if (recording_active_) {
            finalize_event_recording();
        }
        rtsp_pusher_.stop();
        encoder_.close();
        ring_.clear();

        std::printf("[%s] Stopped | total_frames=%" PRIu64 " | saved_events=%u"
                    " | rtsp_sent=%" PRIu64 " | rtsp_drop=%" PRIu64 "\n",
                    config().node_id.c_str(),
                    total_frames_,
                    saved_events_,
                    rtsp_pusher_.sent_packets(),
                    rtsp_pusher_.dropped_packets());
        std::fflush(stdout);
    }

private:
    bool lazy_init_pipeline(int width, int height) {
        std::error_code ec;
        std::filesystem::create_directories(params_.record_dir, ec);

        H264EncoderConfig enc_cfg;
        enc_cfg.width = width;
        enc_cfg.height = height;
        enc_cfg.fps = params_.fps;
        enc_cfg.bit_rate = params_.bit_rate;
        enc_cfg.gop_size = params_.fps;  // 1 秒 1 个 IDR
        enc_cfg.max_b_frames = 0;
        enc_cfg.thread_count = params_.thread_count;
        enc_cfg.global_header = true;

        if (!encoder_.init(enc_cfg)) {
            std::fprintf(stderr, "[%s] Failed to init H264Encoder (%dx%d@%d)\n",
                         config().node_id.c_str(), width, height, params_.fps);
            return false;
        }

        if (!params_.rtsp_url.empty()) {
            RtspPusherConfig rtsp_cfg;
            rtsp_cfg.rtsp_url = params_.rtsp_url;
            rtsp_cfg.max_queue_size = static_cast<std::size_t>(params_.fps);
            rtsp_cfg.io_timeout_ms = params_.rtsp_timeout_ms;
            rtsp_cfg.reconnect_interval_ms = 2000;
            rtsp_enabled_ = rtsp_pusher_.start(rtsp_cfg, encoder_.codec_ctx(), encoder_.time_base());
        }

        encoder_ready_ = true;
        std::printf("[%s] Pipeline Ready | %dx%d@%d fps | bitrate=%lld bps | pre=%.1fs post=%.1fs | rtsp='%s'\n",
                    config().node_id.c_str(),
                    width,
                    height,
                    params_.fps,
                    static_cast<long long>(params_.bit_rate),
                    params_.pre_sec,
                    params_.post_sec,
                    params_.rtsp_url.empty() ? "disabled" : params_.rtsp_url.c_str());
        std::fflush(stdout);
        return true;
    }

    // 🟡 核心：单个编码包同时驱动 3 条零重编码路径（环形预录 + RTSP 推流 + 事件落盘）
    void on_encoded_packet(const AVPacket* pkt) {
        if (pkt == nullptr) {
            return;
        }

        // 1. 写入 5 秒 IDR 环形预录缓冲
        (void)ring_.push(pkt);

        // 2. 非阻塞送入 RTSP 独立推流线程
        if (rtsp_enabled_) {
            (void)rtsp_pusher_.enqueue(pkt);
        }

        // 3. 事件录像状态机
        if (recording_active_) {
            if (!muxer_.write_packet(pkt)) {
                std::fprintf(stderr, "[%s] Event muxer write failed, aborting file\n",
                             config().node_id.c_str());
                (void)muxer_.close(false);
                recording_active_ = false;
                return;
            }
            if (pkt->pts >= record_end_pts_) {
                finalize_event_recording();
            }
        } else if (g_event_trigger != 0) {
            start_event_recording(pkt->pts);
        }
    }

    void start_event_recording(int64_t trigger_pts) {
        auto pre_packets = ring_.extract_pre_event_packets(params_.pre_sec);
        if (pre_packets.empty()) {
            // 环形缓冲尚无 IDR 关键帧时保留 g_event_trigger，待首个 IDR 入队后立即触发
            std::fprintf(stderr, "[%s] Defer trigger: ring buffer has no IDR keyframe yet\n",
                         config().node_id.c_str());
            return;
        }
        g_event_trigger = 0;

        ++event_counter_;
        const std::string out_path =
            params_.record_dir + "/event_" + std::to_string(event_counter_) +
            "_pts" + std::to_string(trigger_pts) + ".mp4";

        if (!muxer_.open(out_path, encoder_.codec_ctx(), encoder_.time_base())) {
            EncodedRingBuffer::free_packets(pre_packets);
            return;
        }

        bool write_ok = true;
        for (const AVPacket* pre_pkt : pre_packets) {
            if (!muxer_.write_packet(pre_pkt)) {
                write_ok = false;
                break;
            }
        }
        const std::size_t pre_count = pre_packets.size();
        const int64_t first_pre_pts = pre_packets.front()->pts;
        EncodedRingBuffer::free_packets(pre_packets);

        if (!write_ok) {
            (void)muxer_.close(false);
            return;
        }

        const int64_t post_frames =
            static_cast<int64_t>(std::llround(params_.post_sec * static_cast<double>(params_.fps)));
        record_end_pts_ = trigger_pts + post_frames;
        recording_active_ = true;

        std::printf("[%s] Event #%u STARTED -> '%s' (pre=%zu pkts from IDR pts=%" PRId64
                    ", target_end_pts=%" PRId64 ")\n",
                    config().node_id.c_str(),
                    event_counter_,
                    out_path.c_str(),
                    pre_count,
                    first_pre_pts,
                    record_end_pts_);
        std::fflush(stdout);

        if (trigger_pts >= record_end_pts_) {
            finalize_event_recording();
        }
    }

    void finalize_event_recording() {
        const std::string saved_path = muxer_.final_path();
        const uint64_t pkts = muxer_.written_packets();
        const bool ok = muxer_.close(true);
        recording_active_ = false;

        if (ok) {
            ++saved_events_;
            std::printf("[%s] Event SAVED -> '%s' (total_pkts=%" PRIu64 ", ~%.2fs)\n",
                        config().node_id.c_str(),
                        saved_path.c_str(),
                        pkts,
                        static_cast<double>(pkts) / static_cast<double>(params_.fps));
            std::fflush(stdout);
        }
    }

    StreamRecordParams params_;
    EncodedRingBuffer ring_;
    H264Encoder encoder_;
    Mp4EventMuxer muxer_;
    RtspPusher rtsp_pusher_;

    bool encoder_ready_{false};
    bool rtsp_enabled_{false};
    bool recording_active_{false};
    bool auto_triggered_{false};

    int64_t next_pts_{0};
    int64_t record_end_pts_{0};
    uint32_t event_counter_{0};
    uint32_t saved_events_{0};

    uint64_t first_frame_ns_{0};
    uint64_t window_start_ns_{0};
    uint64_t total_frames_{0};
    uint64_t window_frames_{0};
};

}  // namespace

int main(int argc, char* argv[]) {
    auto cli = parse_node_cli_args(argc, argv);
    if (!cli.ok) {
        std::fprintf(stderr, "[zf_stream_record_node] %s\n", cli.error_msg.c_str());
        return 1;
    }

    StreamRecordParams params;
    try {
        if (auto it = cli.params.find("fps"); it != cli.params.end()) {
            params.fps = std::stoi(it->second);
        }
        if (auto it = cli.params.find("bitrate_kbps"); it != cli.params.end()) {
            params.bit_rate = static_cast<int64_t>(std::stoll(it->second)) * 1000;
        }
        if (auto it = cli.params.find("threads"); it != cli.params.end()) {
            params.thread_count = std::stoi(it->second);
        }
        if (auto it = cli.params.find("pre_sec"); it != cli.params.end()) {
            params.pre_sec = std::stod(it->second);
        }
        if (auto it = cli.params.find("post_sec"); it != cli.params.end()) {
            params.post_sec = std::stod(it->second);
        }
        if (auto it = cli.params.find("auto_trigger_sec"); it != cli.params.end()) {
            params.auto_trigger_sec = std::stod(it->second);
        }
        if (auto it = cli.params.find("record_dir"); it != cli.params.end()) {
            params.record_dir = it->second;
        }
        if (auto it = cli.params.find("rtsp_url"); it != cli.params.end()) {
            params.rtsp_url = it->second;
        }
        if (auto it = cli.params.find("rtsp_timeout_ms"); it != cli.params.end()) {
            params.rtsp_timeout_ms = static_cast<uint32_t>(std::stoul(it->second));
        }
    } catch (const std::exception& ex) {
        std::fprintf(stderr, "[zf_stream_record_node] Invalid parameter format: %s\n", ex.what());
        return 1;
    }

    if (params.fps <= 0 || params.bit_rate <= 0 || params.thread_count < 0 ||
        params.pre_sec < 0.0 || params.post_sec < 0.0 || params.auto_trigger_sec < 0.0) {
        std::fprintf(stderr,
                     "[zf_stream_record_node] Invalid parameter range (fps=%d, bitrate=%lld, threads=%d, pre=%.2f, post=%.2f)\n",
                     params.fps,
                     static_cast<long long>(params.bit_rate),
                     params.thread_count,
                     params.pre_sec,
                     params.post_sec);
        return 1;
    }

    // 使用 SA_RESTART 安装 SIGUSR1，保证运行时触发录像不打断 OperatorNode 的 epoll_wait
    struct sigaction sa {};
    sa.sa_handler = handle_usr1_trigger;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = SA_RESTART;
    sigaction(SIGUSR1, &sa, nullptr);

    StreamRecordNode node(std::move(cli.runtime), std::move(params));
    return node.run();
}
