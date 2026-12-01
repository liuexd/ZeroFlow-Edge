#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <gtest/gtest.h>
#include <optional>
#include <string>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>
#include <utility>

#include "../support/slow_consumer_scenario.hpp"
#include "zeroflow/common/clock.hpp"
#include "zeroflow/core/coordinator.hpp"
#include "zeroflow/ipc/shm_arena.hpp"
#include "zeroflow/ipc/uds_channel.hpp"

using namespace std::chrono_literals;
using namespace zeroflow::core;
using namespace zeroflow::ipc;
using namespace zeroflow::test_support;

namespace {

struct FirstFrame {
    pid_t pid{-1};
    uint64_t ns{0};
};

std::optional<FirstFrame> wait_for_first_frame(const std::string& path,
                                               std::chrono::milliseconds timeout,
                                               pid_t previous_pid = -1,
                                               uint64_t earliest_ns = 0) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    do {
        FirstFrame frame;
        std::ifstream marker(path);
        if (marker >> frame.pid >> frame.ns && frame.pid > 0 && frame.ns > 0 &&
            frame.pid != previous_pid && frame.ns >= earliest_ns) {
            return frame;
        }
        std::this_thread::sleep_for(5ms);
    } while (std::chrono::steady_clock::now() < deadline);
    return std::nullopt;
}

}  // namespace

TEST(Day8FaultIsolationTest, EagainSendRollbackReclaimsSlotImmediately) {
    const std::string tag = "eagain_" + std::to_string(getpid());
    const std::string pool = "zf_day8_" + tag;
    const std::string sock = make_port_socket_path(tag, "pub", "out");

    PosixShmArena creator(pool, ArenaRole::kCreator, 4, 4096);
    ASSERT_TRUE(creator.init());
    PosixShmArena producer(pool, ArenaRole::kProducer);
    ASSERT_TRUE(producer.init());

    UdsPublisherPort pub(sock);
    ASSERT_TRUE(pub.bind_and_listen());

    // sub0 为快消费者，sub1 故意不调用 recv 并将接收缓冲调小以快速触发真实内核 EAGAIN
    UdsSubscriberPort sub0(sock, 0);
    UdsSubscriberPort sub1(sock, 1);
    ASSERT_TRUE(sub0.connect_with_retry(1000, 5));
    ASSERT_TRUE(sub1.connect_with_retry(1000, 5));

    const int small_buf = 4096;
    ASSERT_EQ(setsockopt(sub1.fd(), SOL_SOCKET, SO_RCVBUF, &small_buf, sizeof(small_buf)), 0);

    ASSERT_EQ(pub.active_subscriber_mask(), 0x03u);

    // 先灌满 sub1 的内核缓冲直至触发真实 EAGAIN
    SlotDescriptor filler{};
    filler.slot_index = 0;
    bool hit_eagain = false;
    for (int i = 0; i < 4096; ++i) {
        const auto rep = pub.broadcast_to_mask(filler, 0x02u);
        if ((rep.eagain_mask & 0x02u) != 0) {
            hit_eagain = true;
            break;
        }
    }
    ASSERT_TRUE(hit_eagain) << "Expected UDS send to hit kernel EAGAIN on unconsumed peer";

    // 分配真实槽位提交给 mask=0b11 (sub0 + sub1)，模拟 sub1 遇 EAGAIN 后发布端代为回滚
    auto wslot = producer.allocate_slot();
    ASSERT_TRUE(wslot.has_value());
    const uint64_t port_key = port_key_for_socket_path(sock);
    auto desc = producer.commit_slot(
        wslot->slot_index, 64, 0x03u, 99, 1000, 64, 1, PixelFormat::kBgr24, port_key);
    ASSERT_TRUE(desc.has_value());

    const auto rep = pub.broadcast_to_mask(*desc, 0x03u);
    EXPECT_EQ(rep.delivered_count, 1u);
    EXPECT_EQ(rep.eagain_mask, 0x02u);
    EXPECT_EQ(rep.failed_mask, 0x02u);
    EXPECT_EQ(rep.disconnected_mask, 0u);
    EXPECT_EQ(pub.active_subscriber_mask(), 0x03u);

    // 核心回滚分支：按 failed_mask 代为扣回 sub1 的引用计数
    uint32_t failed = rep.failed_mask;
    while (failed != 0) {
        const uint32_t sub_id = static_cast<uint32_t>(__builtin_ctz(failed));
        EXPECT_TRUE(producer.release_slot(desc->slot_index, sub_id, desc->generation));
        failed &= (failed - 1u);
    }

    // 此时 sub1 已剥离，仅剩 sub0 持有 ref_count == 1
    EXPECT_EQ(creator.slot_meta_array()[desc->slot_index].ref_count.load(), 1u);
    EXPECT_EQ(creator.slot_meta_array()[desc->slot_index].subscriber_mask.load(), 0x01u);
    EXPECT_EQ(creator.count_inflight_slots(0), 1u);
    EXPECT_EQ(creator.count_inflight_slots(1), 0u);

    // sub0 正常消费释放后，槽位应立即回归 kFree 且 generation 自增
    PosixShmArena consumer0(pool, ArenaRole::kConsumer);
    ASSERT_TRUE(consumer0.init());
    SlotDescriptor rx{};
    ASSERT_EQ(sub0.recv_descriptor(rx), RecvStatus::kOk);
    {
        auto r0 = consumer0.acquire_slot(rx, 0);
        ASSERT_TRUE(r0.has_value());
    }
    EXPECT_EQ(creator.slot_meta_array()[desc->slot_index].ref_count.load(), 0u);
    EXPECT_EQ(creator.slot_meta_array()[desc->slot_index].state.load(),
              static_cast<uint32_t>(SlotState::kFree));
    EXPECT_EQ(creator.slot_meta_array()[desc->slot_index].generation.load(), 1u);
    EXPECT_EQ(creator.count_free_slots(), 4u);

    // Advance the allocation cursor to reuse the original slot at its next generation.
    for (uint32_t i = 0; i < creator.slot_count(); ++i) {
        const auto write = producer.allocate_slot();
        ASSERT_TRUE(write.has_value());
        const auto next = producer.commit_slot(write->slot_index, 64, 0x02u, 100 + i,
                                               1000, 64, 1, PixelFormat::kBgr24, port_key);
        ASSERT_TRUE(next.has_value());
        if (i + 1 == creator.slot_count()) {
            ASSERT_EQ(next->slot_index, desc->slot_index);
            EXPECT_FALSE(producer.release_slot(next->slot_index, 1, desc->generation));
            const auto other_port = port_key_for_socket_path(sock + ".other");
            EXPECT_FALSE(creator.release_slot_for_port(next->slot_index, 1, other_port));
            EXPECT_EQ(creator.count_inflight_slots(1), 1u);
        }
        EXPECT_TRUE(creator.release_slot_for_port(next->slot_index, 1, port_key));
    }
    EXPECT_EQ(creator.count_free_slots(), 4u);

    sub1.close_fd();
    const auto disconnected = pub.broadcast_to_mask(filler, 0x06u);
    EXPECT_EQ(disconnected.delivered_count, 0u);
    EXPECT_EQ(disconnected.disconnected_mask, 0x02u);
    EXPECT_EQ(disconnected.eagain_mask, 0u);
    EXPECT_EQ(disconnected.failed_mask, 0x06u);

    UdsSubscriberPort reconnected(sock, 0);
    ASSERT_TRUE(reconnected.connect_with_retry(1000, 5));
    EXPECT_EQ(pub.active_subscriber_mask(), 0x01u);
    EXPECT_EQ(pub.client_count(), 1u);
    EXPECT_EQ(sub0.recv_descriptor(rx), RecvStatus::kPeerClosed);
    EXPECT_EQ(pub.broadcast_to_mask(filler, 0x01u).delivered_count, 1u);
    EXPECT_EQ(reconnected.recv_descriptor(rx), RecvStatus::kOk);
}

TEST(Day8FaultIsolationTest, SlowConsumerIsolationKeepsFastReaderFullSpeedAndPoolHealthy) {
    SlowConsumerOptions options;
    options.duration_sec = 2;
    const auto result = run_slow_consumer(
        options, "day8_slow_" + std::to_string(getpid()), false);

    ASSERT_TRUE(result.completed);
    EXPECT_GE(result.produced, 58u);
    EXPECT_GE(result.fast_frames * 100u, result.produced * 95u);
    EXPECT_GT(result.slow_frames, 0u);
    EXPECT_GT(result.shed_frames, 0u);
    EXPECT_EQ(result.pool_full_drops, 0u);
    EXPECT_GE(result.min_free, 12u);
    EXPECT_EQ(result.end_free, 16u);
}

TEST(Day8FaultIsolationTest, CoordinatorKillMinusNineRecoveryUnder1500ms) {
    char temporary[] = "/tmp/zf_day8_markers_XXXXXX";
    ASSERT_NE(mkdtemp(temporary), nullptr);
    struct TempDir {
        const char* path;
        ~TempDir() {
            std::error_code error;
            std::filesystem::remove_all(path, error);
        }
    } marker_dir{temporary};
    const std::string marker_path = std::string(marker_dir.path) + "/victim";
    const std::string fast_marker_path = std::string(marker_dir.path) + "/fast";

    const std::string tag = "k9rec_" + std::to_string(getpid());
    PipelineConfig cfg;
    cfg.pipeline_name = "day8_" + tag;
    cfg.shm_pool.pool_name = "zf_day8_pool_" + tag;
    cfg.shm_pool.slot_count = 16;
    cfg.shm_pool.slot_size_mb = 1;
    const std::string shm_path = "/dev/shm/" + cfg.shm_pool.pool_name;
    const std::string socket_path = make_port_socket_path(cfg.pipeline_name, "src_node", "raw_frame");

    const std::string bin_dir = ZEROFLOW_BIN_DIR;

    NodeSpec src;
    src.id = "src_node";
    src.executable = bin_dir + "/zf_dummy_source";
    src.restart_policy = RestartPolicy::kAlways;
    src.outputs = {"raw_frame"};
    src.params["fps"] = "60";
    src.params["payload_bytes"] = "16384";

    NodeSpec fast_sink;
    fast_sink.id = "fast_sink";
    fast_sink.executable = bin_dir + "/zf_dummy_sink";
    fast_sink.restart_policy = RestartPolicy::kAlways;
    fast_sink.inputs.push_back({"in_frame", "src_node", "raw_frame", 0});
    fast_sink.params["first_frame_file"] = fast_marker_path;

    NodeSpec victim_sink;
    victim_sink.id = "victim_sink";
    victim_sink.executable = bin_dir + "/zf_dummy_sink";
    victim_sink.restart_policy = RestartPolicy::kOnFailure;
    victim_sink.inputs.push_back({"in_frame", "src_node", "raw_frame", 0});
    victim_sink.params["first_frame_file"] = marker_path;
    victim_sink.params["delay_ms"] = "200";

    cfg.nodes = {std::move(src), std::move(fast_sink), std::move(victim_sink)};
    ChildProcess coordinator(8s);
    ASSERT_TRUE(coordinator.start([&] {
        CoordinatorOptions opts;
        opts.max_run_duration_ms = 6000;
        // Instrumented workers may need extra time to run LeakSanitizer at exit.
        opts.shutdown_grace_ms = 6500;
        Coordinator coord(std::move(cfg), opts);
        const int status = coord.run();
        if (status != 0 || coord.total_restarts() != 1 || coord.total_reclaimed_slots() == 0) {
            return 1;
        }
        return 0;
    }));

    const auto fast = wait_for_first_frame(fast_marker_path, 2s);
    const auto initial = wait_for_first_frame(marker_path, 2s);
    ASSERT_TRUE(fast.has_value());
    ASSERT_TRUE(initial.has_value());

    const uint64_t kill_ns = zeroflow::common::now_monotonic_ns();
    ASSERT_EQ(kill(initial->pid, SIGKILL), 0);
    const auto recovered = wait_for_first_frame(marker_path, 2s, initial->pid, kill_ns);
    ASSERT_TRUE(recovered.has_value());

    const double recovery_ms = static_cast<double>(recovered->ns - kill_ns) / 1000000.0;
    std::printf("[Day8 Recovery Audit] old_pid=%d -> new_pid=%d | kill-9 to first-frame = %.3f ms\n",
                initial->pid, recovered->pid, recovery_ms);
    EXPECT_LT(recovery_ms, 1500.0);
    EXPECT_EQ(kill(fast->pid, 0), 0);

    ASSERT_TRUE(coordinator.signal(SIGTERM));
    ASSERT_TRUE(coordinator.wait_for_exit(8s));
    EXPECT_TRUE(coordinator.exited_successfully());
    for (const pid_t pid : {initial->pid, recovered->pid, fast->pid}) {
        EXPECT_EQ(kill(pid, 0), -1);
        EXPECT_EQ(errno, ESRCH);
    }
    EXPECT_EQ(access(shm_path.c_str(), F_OK), -1);
    EXPECT_EQ(errno, ENOENT);
    EXPECT_EQ(access(socket_path.c_str(), F_OK), -1);
    EXPECT_EQ(errno, ENOENT);
}
