#include "mp4_event_muxer.hpp"

extern "C" {
#include <libavutil/avutil.h>
#include <libavutil/dict.h>
#include <libavutil/error.h>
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

Mp4EventMuxer::~Mp4EventMuxer() {
    (void)close(true);
}

bool Mp4EventMuxer::open(const std::string& final_path,
                         const AVCodecContext* enc_ctx,
                         AVRational src_time_base) {
    (void)close(false);

    if (final_path.empty() || enc_ctx == nullptr) {
        return false;
    }
    final_path_ = final_path;
    tmp_path_ = final_path + ".part";
    src_time_base_ = src_time_base;
    header_written_ = false;
    has_base_pts_ = false;
    base_pts_ = 0;
    last_rel_pts_ = -1;
    written_packets_ = 0;

    int ret = avformat_alloc_output_context2(
        &fmt_ctx_, nullptr, "mp4", tmp_path_.c_str());
    if (ret < 0 || fmt_ctx_ == nullptr) {
        std::fprintf(stderr, "[Mp4EventMuxer] avformat_alloc_output_context2 failed: %s\n",
                     av_err_string(ret).c_str());
        (void)close(false);
        return false;
    }

    stream_ = avformat_new_stream(fmt_ctx_, nullptr);
    if (stream_ == nullptr) {
        (void)close(false);
        return false;
    }

    ret = avcodec_parameters_from_context(stream_->codecpar, enc_ctx);
    if (ret < 0) {
        std::fprintf(stderr, "[Mp4EventMuxer] avcodec_parameters_from_context failed: %s\n",
                     av_err_string(ret).c_str());
        (void)close(false);
        return false;
    }
    stream_->codecpar->codec_tag = 0;
    stream_->time_base = src_time_base_;

    if ((fmt_ctx_->oformat->flags & AVFMT_NOFILE) == 0) {
        ret = avio_open(&fmt_ctx_->pb, tmp_path_.c_str(), AVIO_FLAG_WRITE);
        if (ret < 0) {
            std::fprintf(stderr, "[Mp4EventMuxer] avio_open('%s') failed: %s\n",
                         tmp_path_.c_str(), av_err_string(ret).c_str());
            (void)close(false);
            return false;
        }
    }

    AVDictionary* mux_opts = nullptr;
    av_dict_set(&mux_opts, "movflags", "+faststart", 0);
    ret = avformat_write_header(fmt_ctx_, &mux_opts);
    av_dict_free(&mux_opts);
    if (ret < 0) {
        std::fprintf(stderr, "[Mp4EventMuxer] avformat_write_header failed: %s\n",
                     av_err_string(ret).c_str());
        (void)close(false);
        return false;
    }
    header_written_ = true;

    work_pkt_ = av_packet_alloc();
    if (work_pkt_ == nullptr) {
        (void)close(false);
        return false;
    }
    return true;
}

bool Mp4EventMuxer::write_packet(const AVPacket* in_pkt) {
    if (fmt_ctx_ == nullptr || stream_ == nullptr || work_pkt_ == nullptr ||
        in_pkt == nullptr || in_pkt->size <= 0) {
        return false;
    }

    const int64_t pkt_pts =
        (in_pkt->pts != AV_NOPTS_VALUE)
            ? in_pkt->pts
            : (has_base_pts_ ? (base_pts_ + last_rel_pts_ + 1) : 0);

    if (!has_base_pts_) {
        base_pts_ = pkt_pts;
        has_base_pts_ = true;
    }

    int64_t rel_pts = pkt_pts - base_pts_;
    if (rel_pts < 0) {
        rel_pts = 0;
    }
    if (written_packets_ > 0 && rel_pts <= last_rel_pts_) {
        rel_pts = last_rel_pts_ + 1;
    }
    last_rel_pts_ = rel_pts;

    av_packet_unref(work_pkt_);
    int ret = av_packet_ref(work_pkt_, in_pkt);
    if (ret < 0) {
        return false;
    }

    work_pkt_->pts = rel_pts;
    work_pkt_->dts = rel_pts;
    work_pkt_->duration = (in_pkt->duration > 0) ? in_pkt->duration : 1;
    work_pkt_->pos = -1;
    work_pkt_->stream_index = stream_->index;
    av_packet_rescale_ts(work_pkt_, src_time_base_, stream_->time_base);

    ret = av_interleaved_write_frame(fmt_ctx_, work_pkt_);
    av_packet_unref(work_pkt_);
    if (ret < 0) {
        std::fprintf(stderr, "[Mp4EventMuxer] av_interleaved_write_frame failed: %s\n",
                     av_err_string(ret).c_str());
        return false;
    }

    ++written_packets_;
    return true;
}

bool Mp4EventMuxer::close(bool commit) noexcept {
    const bool can_commit = commit && header_written_ && written_packets_ > 0;
    bool ok = commit ? can_commit : true;

    if (work_pkt_ != nullptr) {
        av_packet_free(&work_pkt_);
    }

    if (fmt_ctx_ != nullptr) {
        if (can_commit) {
            if (av_write_trailer(fmt_ctx_) < 0) {
                ok = false;
            }
        }
        if ((fmt_ctx_->oformat->flags & AVFMT_NOFILE) == 0 && fmt_ctx_->pb != nullptr) {
            if (avio_closep(&fmt_ctx_->pb) < 0) {
                ok = false;
            }
        }
        avformat_free_context(fmt_ctx_);
        fmt_ctx_ = nullptr;
        stream_ = nullptr;
    }

    if (!tmp_path_.empty()) {
        if (ok && can_commit) {
            if (std::rename(tmp_path_.c_str(), final_path_.c_str()) != 0) {
                std::remove(tmp_path_.c_str());
                ok = false;
            }
        } else {
            std::remove(tmp_path_.c_str());
        }
    }
    tmp_path_.clear();
    header_written_ = false;
    has_base_pts_ = false;
    base_pts_ = 0;
    last_rel_pts_ = -1;
    written_packets_ = 0;
    return ok;
}

}  // namespace zeroflow::nodes
