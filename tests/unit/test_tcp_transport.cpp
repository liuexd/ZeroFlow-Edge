#include <cstring>
#include <gtest/gtest.h>
#include <sys/wait.h>
#include <unistd.h>
#include <vector>

#include "zeroflow/common/clock.hpp"
#include "zeroflow/common/crc32.hpp"
#include "zeroflow/core/pipeline_config.hpp"
#include "zeroflow/ipc/tcp_transport.hpp"

using namespace zeroflow::core;
using namespace zeroflow::ipc;

TEST(TcpTransportTest, OneWriterTwoReadersAndBufferReuse) {
    TcpPublisher pub(0);  // 使用端口 0 让内核分配空闲端口，避免并行冲突
    ASSERT_TRUE(pub.bind_and_listen());
    const uint16_t port = pub.bound_port();
    ASSERT_GT(port, 0u);

    constexpr uint32_t kReaders = 2;
    constexpr uint32_t kFrames = 5;
    constexpr std::size_t kPayloadBytes = 256 * 1024;  // 256 KiB

    std::vector<pid_t> pids;
    for (uint32_t r = 0; r < kReaders; ++r) {
        const pid_t pid = fork();
        ASSERT_GE(pid, 0);
        if (pid == 0) {
            TcpSubscriber sub("127.0.0.1", port);
            if (!sub.connect_with_retry(2000, 5)) {
                _exit(1);
            }

            std::vector<uint8_t> buf;
            buf.reserve(kPayloadBytes);
            const std::size_t initial_cap = buf.capacity();

            uint32_t ok_frames = 0;
            for (uint32_t i = 0; i < kFrames; ++i) {
                SlotDescriptor hdr{};
                if (sub.recv_frame(hdr, buf) != TcpRecvStatus::kOk) {
                    _exit(2);
                }
                if (buf.capacity() != initial_cap || buf.size() != kPayloadBytes) {
                    _exit(3);
                }
                const std::size_t body_len = kPayloadBytes - sizeof(uint32_t);
                uint32_t expected_crc = 0;
                std::memcpy(&expected_crc, buf.data() + body_len, sizeof(uint32_t));
                if (zeroflow::common::compute_crc32(buf.data(), body_len) != expected_crc) {
                    _exit(4);
                }
                ++ok_frames;
            }
            _exit(ok_frames == kFrames ? 0 : 5);
        }
        pids.push_back(pid);
    }

    ASSERT_TRUE(pub.accept_clients(kReaders, 2000));
    EXPECT_EQ(pub.client_count(), kReaders);

    std::vector<uint8_t> tx_buf(kPayloadBytes, 0xAB);
    const std::size_t body_len = kPayloadBytes - sizeof(uint32_t);

    for (uint32_t seq = 1; seq <= kFrames; ++seq) {
        std::memcpy(tx_buf.data(), &seq, sizeof(seq));
        const uint32_t crc = zeroflow::common::compute_crc32(tx_buf.data(), body_len);
        std::memcpy(tx_buf.data() + body_len, &crc, sizeof(uint32_t));

        SlotDescriptor hdr{};
        hdr.frame_seq = seq;
        hdr.timestamp_us = zeroflow::common::now_monotonic_us();
        hdr.payload_bytes = static_cast<uint32_t>(kPayloadBytes);
        hdr.width = 1920;
        hdr.height_and_fmt = pack_height_and_fmt(1080, PixelFormat::kBgr24);

        EXPECT_EQ(pub.broadcast_frame(hdr, tx_buf.data(), tx_buf.size()), kReaders);
    }

    pub.close_all();

    for (pid_t pid : pids) {
        int status = 0;
        ASSERT_EQ(waitpid(pid, &status, 0), pid);
        ASSERT_TRUE(WIFEXITED(status));
        EXPECT_EQ(WEXITSTATUS(status), 0);
    }
}

TEST(TcpTransportTest, YamlBackendSwitchParsing) {
    const std::string yaml_tcp = R"(
pipeline_name: cmp_tcp
transport: tcp
nodes:
  - id: cap
    executable: ./cap
    outputs: [raw]
)";
    auto res_tcp = load_pipeline_config_from_string(yaml_tcp);
    ASSERT_TRUE(res_tcp.ok) << res_tcp.error_msg;
    EXPECT_EQ(res_tcp.config.transport, TransportBackend::kTcp);

    const std::string yaml_bad = R"(
pipeline_name: cmp_bad
transport: udp_invalid
nodes:
  - id: cap
    executable: ./cap
)";
    auto res_bad = load_pipeline_config_from_string(yaml_bad);
    EXPECT_FALSE(res_bad.ok);
}