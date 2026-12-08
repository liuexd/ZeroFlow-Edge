#include "rtsp_pusher.hpp"

extern "C" {
#include <libavutil/avutil.h>
#include <libavutil/dict.h>
#include <libavutil/error.h>
}

#include <chrono>
#include <cstdio>

namespace zeroflow::nodes {
namespace {

std::string av_err_string(int errnum) {
    char buf[AV_ERROR_MAX_STRING_SIZE]{};
    av_strerror(errnum, buf, sizeof(buf));
    return std::string(buf);
}

}  // namespace

RtspPusher::~RtspPusher() {
    stop();
}

uint64_t RtspPusher::steady_now_ns() noexcept {
    using namespace std::chrono;
    return static_cast<uint64_t>(
        duration_cast<nanoseconds>(steady_clock::now().time_since_epoch()).count());
}

int RtspPusher::avio_interrupt_cb(void* opaque) noexcept {
    auto* self = static_cast<RtspPusher*>(opaque);
    if (self == nullptr) {
        return 1;
    }
    if (self->stop_requested_.load(std::memory_order_acquire)) {
        return 1;
    }
    const uint64_t deadline = self->io_deadline_ns_.load(std::memory_order_acquire);
    if (deadline != 0 && steady_now_ns() > deadline) {
        return 1;
    }
    return 0;
}

void RtspPusher::arm_io_deadline() noexcept {
    const uint64_t timeout_ns =
        static_cast<uint64_t>(cfg_.io_timeout_ms) * 1000000ULL;
    io_deadline_ns_.store(steady_now_ns() + timeout_ns, std::memory_order_release);
}

void RtspPusher::disarm_io_deadline() noexcept {
    io_deadline_ns_.store(0, std::memory_order_release);
}

bool RtspPusher::start(const RtspPusherConfig& cfg,
                       const AVCodecContext* enc_ctx,
                       AVRational src_time_base) {
    stop();

    if (cfg.rtsp_url.empty() || enc_ctx == nullptr) {
        return false;
    }

    avformat_network_init();

    codecpar_ = avcodec_parameters_alloc();
    if (codecpar_ == nullptr) {
        return false;
    }
    if (avcodec_parameters_from_context(codecpar_, enc_ctx) < 0) {
        avcodec_parameters_free(&codecpar_);
        return false;
    }
    codecpar_->codec_tag = 0;

    cfg_ = cfg;
    if (cfg_.max_queue_size == 0) {
        cfg_.max_queue_size = 30;
    }
    src_time_base_ = src_time_base;

    {
        std::lock_guard<std::mutex> lock(mu_);
        drop_until_idr_ = false;
    }
    stop_requested_.store(false, std::memory_order_release);
    connected_.store(false, std::memory_order_release);
    io_deadline_ns_.store(0, std::memory_order_release);
    sent_packets_.store(0, std::memory_order_relaxed);
    dropped_packets_.store(0, std::memory_order_relaxed);
    reconnect_count_.store(0, std::memory_order_relaxed);
    running_.store(true, std::memory_order_release);

    worker_ = std::thread(&RtspPusher::worker_loop, this);
    return true;
}

void RtspPusher::stop() noexcept {
    if (!running_.exchange(false, std::memory_order_acq_rel)) {
        if (codecpar_ != nullptr) {
            avcodec_parameters_free(&codecpar_);
        }
        return;
    }

    stop_requested_.store(true, std::memory_order_release);
    cv_.notify_all();
    if (worker_.joinable()) {
        worker_.join();
    }

    {
        std::lock_guard<std::mutex> lock(mu_);
        while (!queue_.empty()) {
            AVPacket* pkt = queue_.front();
            queue_.pop_front();
            av_packet_free(&pkt);
        }
        drop_until_idr_ = false;
    }
    if (codecpar_ != nullptr) {
        avcodec_parameters_free(&codecpar_);
    }
    connected_.store(false, std::memory_order_release);
}

bool RtspPusher::enqueue(const AVPacket* pkt) noexcept {
    if (!running_.load(std::memory_order_acquire) || pkt == nullptr) {
        return false;
    }

    {
        std::lock_guard<std::mutex> lock(mu_);
        if (queue_.size() >= cfg_.max_queue_size) {
            dropped_packets_.fetch_add(1, std::memory_order_relaxed);
            drop_until_idr_ = true;
            return false;
        }
        // 发生过队尾丢包后，入队侧直接丢弃后续非 IDR P 帧，避免队列尾部出现参考帧断裂
        if (drop_until_idr_) {
            if ((pkt->flags & AV_PKT_FLAG_KEY) == 0) {
                dropped_packets_.fetch_add(1, std::memory_order_relaxed);
                return false;
            }
            drop_until_idr_ = false;
        }
        AVPacket* cloned = av_packet_clone(pkt);
        if (cloned == nullptr) {
            dropped_packets_.fetch_add(1, std::memory_order_relaxed);
            drop_until_idr_ = true;
            return false;
        }
        queue_.push_back(cloned);
    }
    cv_.notify_one();
    return true;
}

bool RtspPusher::open_connection() {
    close_connection(false);

    int ret = avformat_alloc_output_context2(
        &fmt_ctx_, nullptr, "rtsp", cfg_.rtsp_url.c_str());
    if (ret < 0 || fmt_ctx_ == nullptr) {
        return false;
    }

    fmt_ctx_->interrupt_callback.callback = &RtspPusher::avio_interrupt_cb;
    fmt_ctx_->interrupt_callback.opaque = this;

    stream_ = avformat_new_stream(fmt_ctx_, nullptr);
    if (stream_ == nullptr) {
        close_connection(false);
        return false;
    }

    ret = avcodec_parameters_copy(stream_->codecpar, codecpar_);
    if (ret < 0) {
        close_connection(false);
        return false;
    }
    stream_->codecpar->codec_tag = 0;
    stream_->time_base = src_time_base_;

    AVDictionary* opts = nullptr;
    av_dict_set(&opts, "rtsp_transport", "tcp", 0);

    arm_io_deadline();
    ret = avformat_write_header(fmt_ctx_, &opts);
    disarm_io_deadline();
    av_dict_free(&opts);

    if (ret < 0) {
        std::fprintf(stderr, "[RtspPusher] Connect '%s' failed: %s\n",
                     cfg_.rtsp_url.c_str(), av_err_string(ret).c_str());
        close_connection(false);
        return false;
    }

    connected_.store(true, std::memory_order_release);
    std::printf("[RtspPusher] Connected to '%s'\n", cfg_.rtsp_url.c_str());
    std::fflush(stdout);
    return true;
}

void RtspPusher::close_connection(bool write_trailer) noexcept {
    connected_.store(false, std::memory_order_release);
    if (fmt_ctx_ != nullptr) {
        if (write_trailer) {
            arm_io_deadline();
            (void)av_write_trailer(fmt_ctx_);
            disarm_io_deadline();
        }
        avformat_free_context(fmt_ctx_);
        fmt_ctx_ = nullptr;
        stream_ = nullptr;
    }
}

void RtspPusher::worker_loop() {
    uint64_t next_reconnect_ns = 0;
    bool wait_for_idr = true;
    bool has_base_pts = false;
    int64_t base_pts = 0;
    int64_t last_rel_pts = -1;

    while (!stop_requested_.load(std::memory_order_acquire)) {
        AVPacket* pkt = nullptr;

        {
            std::unique_lock<std::mutex> lock(mu_);
            cv_.wait(lock, [this]() {
                return stop_requested_.load(std::memory_order_acquire) || !queue_.empty();
            });
            if (stop_requested_.load(std::memory_order_acquire)) {
                break;
            }
            pkt = queue_.front();
            queue_.pop_front();
        }

        if (fmt_ctx_ == nullptr) {
            const uint64_t now = steady_now_ns();
            if (now < next_reconnect_ns) {
                av_packet_free(&pkt);
                dropped_packets_.fetch_add(1, std::memory_order_relaxed);
                continue;
            }

            if (!open_connection()) {
                reconnect_count_.fetch_add(1, std::memory_order_relaxed);
                next_reconnect_ns =
                    steady_now_ns() +
                    static_cast<uint64_t>(cfg_.reconnect_interval_ms) * 1000000ULL;
                av_packet_free(&pkt);
                dropped_packets_.fetch_add(1, std::memory_order_relaxed);
                continue;
            }

            wait_for_idr = true;
            has_base_pts = false;
            base_pts = 0;
            last_rel_pts = -1;
        }

        if (wait_for_idr) {
            if ((pkt->flags & AV_PKT_FLAG_KEY) == 0) {
                av_packet_free(&pkt);
                dropped_packets_.fetch_add(1, std::memory_order_relaxed);
                continue;
            }
            wait_for_idr = false;
        }

        const int64_t pkt_pts =
            (pkt->pts != AV_NOPTS_VALUE)
                ? pkt->pts
                : (has_base_pts ? (base_pts + last_rel_pts + 1) : 0);

        if (!has_base_pts) {
            base_pts = pkt_pts;
            has_base_pts = true;
        }

        int64_t rel_pts = pkt_pts - base_pts;
        if (rel_pts < 0) {
            rel_pts = 0;
        }
        if (last_rel_pts >= 0 && rel_pts <= last_rel_pts) {
            rel_pts = last_rel_pts + 1;
        }
        last_rel_pts = rel_pts;

        pkt->pts = rel_pts;
        pkt->dts = rel_pts;
        pkt->duration = (pkt->duration > 0) ? pkt->duration : 1;
        pkt->pos = -1;
        pkt->stream_index = stream_->index;
        av_packet_rescale_ts(pkt, src_time_base_, stream_->time_base);

        arm_io_deadline();
        const int ret = av_interleaved_write_frame(fmt_ctx_, pkt);
        disarm_io_deadline();
        av_packet_free(&pkt);

        if (ret < 0) {
            std::fprintf(stderr, "[RtspPusher] Write failed (%s), switching to reconnect backoff\n",
                         av_err_string(ret).c_str());
            close_connection(false);
            reconnect_count_.fetch_add(1, std::memory_order_relaxed);
            dropped_packets_.fetch_add(1, std::memory_order_relaxed);
            next_reconnect_ns =
                steady_now_ns() +
                static_cast<uint64_t>(cfg_.reconnect_interval_ms) * 1000000ULL;
            continue;
        }

        sent_packets_.fetch_add(1, std::memory_order_relaxed);
    }

    close_connection(fmt_ctx_ != nullptr && !stop_requested_.load(std::memory_order_relaxed));
}

}  // namespace zeroflow::nodes
