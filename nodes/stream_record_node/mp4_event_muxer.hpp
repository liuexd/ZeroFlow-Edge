#pragma once

#include <cstdint>
#include <string>

extern "C" {
#include <libavcodec/avcodec.h>
#include <libavformat/avformat.h>
#include <libavutil//rational.h>
}

namespace zeroflow::nodes {

class Mp4EventMuxer {
public:
    Mp4EventMuxer() = default;
    ~Mp4EventMuxer();

    Mp4EventMuxer(const Mp4EventMuxer&) = delete;
    Mp4EventMuxer& operator=(const Mp4EventMuxer&) = delete;
    
    [[nodiscard]] bool open(const std::string& final_path,
                            const AVCodecContext* enc_ctx,
                            AVRational src_time_base);
    
    [[nodiscard]] bool write_packet(const AVPacket* in_pkt);

    bool close(bool commit = true) noexcept;

    [[nodiscard]] bool is_open() const noexcept {return fmt_ctx_ != nullptr;}
    [[nodiscard]] uint64_t written_packets() const noexcept {return written_packets_;}
    [[nodiscard]] const std::string& final_path() const noexcept {return final_path_;}

private:
    std::string final_path_;
    std::string tmp_path_;
    AVFormatContext* fmt_ctx_{nullptr};
    AVStream* stream_{nullptr};
    AVPacket* work_pkt_{nullptr};
    AVRational src_time_base_{1, 30};

    bool header_written_{false};
    bool has_base_pts_{false};
    int64_t base_pts_{0};
    int64_t last_rel_pts_{-1};
    uint64_t written_packets_{0};
};

}  //namespace zeroflow::nodes