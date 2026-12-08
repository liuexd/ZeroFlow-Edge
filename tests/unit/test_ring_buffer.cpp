#include <cinttypes>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <gtest/gtest.h>
#include <string>
#include <unistd.h>
#include <vector>

extern "C" {
#include <libavformat/avformat.h>
#include <libavutil/avutil.h>
}

#include "encoded_ring_buffer.hpp"
#include "h264_encoder.hpp"
#include "mp4_event_muxer.hpp"

using namespace zeroflow::nodes;

namespace {

AVPacket* make_mock_packet(int64_t pts, bool is_keyframe, int payload_bytes = 256) {
    AVPacket* pkt = av_packet_alloc();
    if (pkt == nullptr) {
        return nullptr;
    }
    if (av_new_packet(pkt, payload_bytes) < 0) {
        av_packet_free(&pkt);
        return nullptr;
    }
    std::memset(pkt->data, static_cast<int>(pts & 0xFF), static_cast<std::size_t>(payload_bytes));
    pkt->pts = pts;
    pkt->dts = pts;
    pkt->duration = 1;
    pkt->flags = is_keyframe ? AV_PKT_FLAG_KEY : 0;
    return pkt;
}

}  // namespace

TEST(RingBufferTest, Push300PacketsExtractsFiveSecondsAlignedToIdrWithZeroLeak) {
    EncodedRingBuffer ring(210, AVRational{1, 30});

    for (int64_t pts = 0; pts < 300; ++pts) {
        const bool is_key = (pts % 30 == 0);
        AVPacket* pkt = make_mock_packet(pts, is_key, 256);
        ASSERT_NE(pkt, nullptr);
        EXPECT_TRUE(ring.push(pkt));
        av_packet_free(&pkt);
    }

    // 环形缓冲容量上限 210，应精准保留 pts 90..299
    EXPECT_EQ(ring.size(), 210u);
    EXPECT_EQ(ring.total_bytes(), 210u * 256u);

    // 最新 pts=299，回溯 5.0 秒(150 帧) 到 pts=149，继续前探对齐到 IDR pts=120
    auto extracted = ring.extract_pre_event_packets(5.0);
    ASSERT_FALSE(extracted.empty());
    EXPECT_NE(extracted.front()->flags & AV_PKT_FLAG_KEY, 0);
    EXPECT_EQ(extracted.front()->pts, 120);
    EXPECT_EQ(extracted.back()->pts, 299);
    EXPECT_EQ(extracted.size(), 180u);

    for (std::size_t i = 0; i < extracted.size(); ++i) {
        EXPECT_EQ(extracted[i]->pts, 120 + static_cast<int64_t>(i));
        EXPECT_EQ(extracted[i]->dts, extracted[i]->pts);
    }

    EncodedRingBuffer::free_packets(extracted);
    EXPECT_TRUE(extracted.empty());
}

TEST(RingBufferTest, NeverReturnsSliceStartingWithPFrameOnShortOrPrefixlessBuffer) {
    EncodedRingBuffer ring(210, AVRational{1, 30});

    // 模拟前 15 帧没有关键帧，直到 pts=30 才出现首个 IDR
    for (int64_t pts = 15; pts < 45; ++pts) {
        AVPacket* pkt = make_mock_packet(pts, pts == 30, 128);
        ASSERT_NE(pkt, nullptr);
        ASSERT_TRUE(ring.push(pkt));
        av_packet_free(&pkt);
    }

    auto extracted = ring.extract_pre_event_packets(5.0);
    ASSERT_EQ(extracted.size(), 15u);
    EXPECT_NE(extracted.front()->flags & AV_PKT_FLAG_KEY, 0);
    EXPECT_EQ(extracted.front()->pts, 30);
    EXPECT_EQ(extracted.back()->pts, 44);

    EncodedRingBuffer::free_packets(extracted);
}

TEST(RingBufferTest, HandlesAvNoptsValueWithoutSignedUnderflow) {
    EncodedRingBuffer ring(32, AVRational{1, 30});
    for (int i = 0; i < 10; ++i) {
        AVPacket* pkt = make_mock_packet(AV_NOPTS_VALUE, i == 2, 64);
        ASSERT_NE(pkt, nullptr);
        ASSERT_TRUE(ring.push(pkt));
        av_packet_free(&pkt);
    }

    auto extracted = ring.extract_pre_event_packets(5.0);
    ASSERT_EQ(extracted.size(), 8u);
    EXPECT_NE(extracted.front()->flags & AV_PKT_FLAG_KEY, 0);
    EncodedRingBuffer::free_packets(extracted);
}

TEST(RingBufferTest, H264EncoderZeroLatencyIdrStreamIntegratesWithRingBuffer) {
    H264EncoderConfig cfg;
    cfg.width = 640;
    cfg.height = 360;
    cfg.fps = 30;
    cfg.bit_rate = 1500000;
    cfg.gop_size = 30;
    cfg.max_b_frames = 0;
    cfg.thread_count = 2;
    cfg.global_header = true;

    H264Encoder encoder;
    ASSERT_TRUE(encoder.init(cfg));
    ASSERT_NE(encoder.codec_ctx(), nullptr);
    // 验证 GLOBAL_HEADER 已正确生成 SPS/PPS extradata（供 Day 13 MP4 封装使用）
    EXPECT_GT(encoder.codec_ctx()->extradata_size, 0);

    EncodedRingBuffer ring(210, encoder.time_base());
    std::vector<uint8_t> bgr(static_cast<std::size_t>(cfg.width * cfg.height * 3), 0);

    uint64_t encoded_pkts = 0;
    uint64_t keyframe_cnt = 0;
    int64_t prev_pts = -1;

    for (int64_t i = 0; i < 180; ++i) {
        // 填充轻微变化的画面像素，避免编码器过度跳过宏块
        std::memset(bgr.data(), static_cast<int>((i * 7) & 0xFF), bgr.size());
        const bool ok = encoder.encode_bgr24(
            bgr.data(), cfg.width, cfg.height, i, [&](const AVPacket* pkt) {
                ++encoded_pkts;
                EXPECT_EQ(pkt->pts, pkt->dts);
                EXPECT_GT(pkt->pts, prev_pts);
                prev_pts = pkt->pts;
                if ((pkt->flags & AV_PKT_FLAG_KEY) != 0) {
                    ++keyframe_cnt;
                }
                EXPECT_TRUE(ring.push(pkt));
            });
        ASSERT_TRUE(ok);
    }

    ASSERT_TRUE(encoder.flush([&](const AVPacket* pkt) {
        ++encoded_pkts;
        EXPECT_TRUE(ring.push(pkt));
    }));

    EXPECT_EQ(encoded_pkts, 180u);
    EXPECT_GE(keyframe_cnt, 6u);  // 180 帧 / gop 30 = 6 个 IDR

    auto slice = ring.extract_pre_event_packets(5.0);
    ASSERT_FALSE(slice.empty());
    EXPECT_NE(slice.front()->flags & AV_PKT_FLAG_KEY, 0);
    EXPECT_GE(slice.size(), 150u);

    std::printf("[Day12 Audit] encoded=%" PRIu64 " pkts | keyframes=%" PRIu64
                " | ring_bytes=%zu | extracted=%zu pkts (first_pts=%lld, is_idr=1)\n",
                encoded_pkts,
                keyframe_cnt,
                ring.total_bytes(),
                slice.size(),
                static_cast<long long>(slice.front()->pts));

    EncodedRingBuffer::free_packets(slice);
}

TEST(RingBufferTest, Mp4EventMuxerPreservesPtsGapsAndRejectsEmptyCommit) {
    H264EncoderConfig cfg;
    cfg.width = 320;
    cfg.height = 180;
    cfg.fps = 30;
    cfg.bit_rate = 800000;
    cfg.gop_size = 30;
    cfg.max_b_frames = 0;
    cfg.thread_count = 1;
    cfg.global_header = true;

    H264Encoder encoder;
    ASSERT_TRUE(encoder.init(cfg));

    const std::string base = "/tmp/zf_muxer_test_" + std::to_string(getpid());
    const std::string empty_mp4 = base + "_empty.mp4";
    const std::string gap_mp4 = base + "_gap.mp4";
    struct FileGuard {
        std::vector<std::string> paths;
        ~FileGuard() {
            std::error_code ec;
            for (const auto& p : paths) {
                std::filesystem::remove(p, ec);
                std::filesystem::remove(p + ".part", ec);
            }
        }
    } guard{{empty_mp4, gap_mp4}};

    // 1. 0 包提交应返回 false 且不残留 .mp4 或 .part
    {
        Mp4EventMuxer empty_muxer;
        ASSERT_TRUE(empty_muxer.open(empty_mp4, encoder.codec_ctx(), encoder.time_base()));
        EXPECT_FALSE(empty_muxer.close(true));
        EXPECT_FALSE(std::filesystem::exists(empty_mp4));
        EXPECT_FALSE(std::filesystem::exists(empty_mp4 + ".part"));
    }

    // 2. 带 PTS 跳变（模拟背压丢帧：100, 101, 102, 110, 111）应精准保留相对时间间隔 0, 1, 2, 10, 11
    Mp4EventMuxer muxer;
    ASSERT_TRUE(muxer.open(gap_mp4, encoder.codec_ctx(), encoder.time_base()));

    const std::vector<int64_t> src_pts = {100, 101, 102, 110, 111};
    std::vector<uint8_t> bgr(static_cast<std::size_t>(cfg.width * cfg.height * 3), 0);
    for (std::size_t idx = 0; idx < src_pts.size(); ++idx) {
        std::memset(bgr.data(), static_cast<int>((idx * 31) & 0xFF), bgr.size());
        ASSERT_TRUE(encoder.encode_bgr24(
            bgr.data(), cfg.width, cfg.height, src_pts[idx], [&](const AVPacket* pkt) {
                EXPECT_TRUE(muxer.write_packet(pkt));
            }));
    }
    ASSERT_TRUE(encoder.flush([&](const AVPacket* pkt) {
        EXPECT_TRUE(muxer.write_packet(pkt));
    }));
    ASSERT_TRUE(muxer.close(true));
    ASSERT_TRUE(std::filesystem::exists(gap_mp4));

    AVFormatContext* in_fmt = nullptr;
    ASSERT_EQ(avformat_open_input(&in_fmt, gap_mp4.c_str(), nullptr, nullptr), 0);
    ASSERT_NE(in_fmt, nullptr);
    ASSERT_GE(avformat_find_stream_info(in_fmt, nullptr), 0);
    ASSERT_EQ(in_fmt->nb_streams, 1u);

    AVStream* st = in_fmt->streams[0];
    AVPacket* rd_pkt = av_packet_alloc();
    ASSERT_NE(rd_pkt, nullptr);

    std::vector<int64_t> muxed_ticks;
    bool first_is_key = false;
    while (av_read_frame(in_fmt, rd_pkt) >= 0) {
        const int64_t tick =
            av_rescale_q(rd_pkt->pts, st->time_base, encoder.time_base());
        if (muxed_ticks.empty()) {
            first_is_key = ((rd_pkt->flags & AV_PKT_FLAG_KEY) != 0);
        }
        muxed_ticks.push_back(tick);
        av_packet_unref(rd_pkt);
    }
    av_packet_free(&rd_pkt);
    avformat_close_input(&in_fmt);

    ASSERT_EQ(muxed_ticks.size(), src_pts.size());
    EXPECT_TRUE(first_is_key);
    EXPECT_EQ(muxed_ticks[0], 0);
    EXPECT_EQ(muxed_ticks[1], 1);
    EXPECT_EQ(muxed_ticks[2], 2);
    EXPECT_EQ(muxed_ticks[3], 10);
    EXPECT_EQ(muxed_ticks[4], 11);
}
