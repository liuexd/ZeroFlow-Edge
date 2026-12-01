#pragma once

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cinttypes>
#include <cstdio>
#include <cstring>
#include <memory>
#include <new>
#include <string>
#include <sys/mman.h>
#include <thread>
#include <unistd.h>
#include <utility>

#include "day8_test_process.hpp"
#include "zeroflow/common/clock.hpp"
#include "zeroflow/core/operator_node.hpp"
#include "zeroflow/ipc/shm_arena.hpp"
#include "zeroflow/ipc/uds_channel.hpp"

namespace zeroflow::test_support {

struct SlowConsumerOptions {
    uint32_t duration_sec{30};
    uint32_t slow_ms{200};
    uint32_t fps{30};
    uint32_t max_inflight{2};
};

struct SlowConsumerResult {
    uint64_t produced{0};
    uint64_t fast_frames{0};
    uint64_t slow_frames{0};
    uint64_t pool_full_drops{0};
    uint64_t shed_frames{0};
    uint64_t rolled_back_sends{0};
    uint32_t min_free{16};
    uint32_t end_free{0};
    bool completed{false};
};

namespace slow_consumer_detail {

using core::NodeRuntimeConfig;
using core::OperatorNode;
using ipc::PixelFormat;
using ipc::ReadOnlySlot;
using ipc::SlotDescriptor;

constexpr uint32_t kSlotCount = 16;
constexpr uint32_t kProducerReady = 1u << 2u;
constexpr uint32_t kAllReady = 0x07u;

struct SharedStats {
    std::atomic<uint32_t> ready{0};
    std::atomic<bool> start{false};
    uint64_t produced{0};
    uint64_t received[2]{0, 0};
    uint64_t pool_full_drops{0};
    uint64_t shed_frames{0};
    uint64_t rolled_back_sends{0};
};

class Producer final : public OperatorNode {
public:
    Producer(NodeRuntimeConfig config, SharedStats& stats)
        : OperatorNode(std::move(config)), stats_(stats) {}

protected:
    bool on_init() override {
        stats_.ready.fetch_or(kProducerReady, std::memory_order_release);
        return true;
    }

    void on_timer() override {
        if (!stats_.start.load(std::memory_order_acquire)) {
            return;
        }

        auto slot = allocate_output_slot();
        if (!slot) {
            ++stats_.pool_full_drops;
            return;
        }

        const uint64_t seq = ++stats_.produced;
        std::memcpy(slot->data, &seq, sizeof(seq));
        (void)publish_output("raw_frame", *slot, sizeof(seq), seq,
                             common::now_monotonic_us(), 64, 1, PixelFormat::kBgr24);
    }

    void on_shutdown() override {
        stats_.shed_frames = shed_slow_subscriber_frames();
        stats_.rolled_back_sends = rolled_back_sends();
    }

private:
    SharedStats& stats_;
};

class Consumer final : public OperatorNode {
public:
    Consumer(NodeRuntimeConfig config, uint32_t id, uint32_t delay_ms, SharedStats& stats)
        : OperatorNode(std::move(config)), id_(id), delay_ms_(delay_ms), stats_(stats) {}

protected:
    bool on_init() override {
        stats_.ready.fetch_or(uint32_t{1} << id_, std::memory_order_release);
        return true;
    }

    void on_input(const std::string&, const SlotDescriptor&, ReadOnlySlot) override {
        ++stats_.received[id_];
        if (delay_ms_ != 0) {
            std::this_thread::sleep_for(std::chrono::milliseconds(delay_ms_));
        }
    }

private:
    uint32_t id_;
    uint32_t delay_ms_;
    SharedStats& stats_;
};

}  // namespace slow_consumer_detail

inline SlowConsumerResult run_slow_consumer(const SlowConsumerOptions& options,
                                             const std::string& tag,
                                             bool report_progress) {
    using namespace std::chrono_literals;
    using Clock = std::chrono::steady_clock;
    using namespace slow_consumer_detail;

    SlowConsumerResult result;
    const std::string pool = "zf_" + tag;
    struct SocketCleanup {
        std::string path;
        ~SocketCleanup() { unlink(path.c_str()); }
    } socket{ipc::make_port_socket_path(tag, "producer", "raw_frame")};

    ipc::PosixShmArena creator(pool, ipc::ArenaRole::kCreator, kSlotCount, 4096);
    if (!creator.init()) {
        std::fputs("Unable to create the slow consumer SHM pool\n", stderr);
        return result;
    }

    void* memory = mmap(nullptr, sizeof(SharedStats), PROT_READ | PROT_WRITE,
                        MAP_SHARED | MAP_ANONYMOUS, -1, 0);
    if (memory == MAP_FAILED) {
        std::perror("mmap");
        return result;
    }
    const auto unmap = [](SharedStats* stats) {
        stats->~SharedStats();
        munmap(stats, sizeof(SharedStats));
    };
    std::unique_ptr<SharedStats, decltype(unmap)> stats(new (memory) SharedStats{}, unmap);

    auto config_for = [&](const char* id) {
        NodeRuntimeConfig cfg;
        cfg.pipeline_name = tag;
        cfg.pool_name = pool;
        cfg.node_id = id;
        return cfg;
    };

    ChildProcess producer;
    ChildProcess fast;
    ChildProcess slow;
    auto run_reader = [&](const char* name, uint32_t id, uint32_t delay) {
        auto cfg = config_for(name);
        cfg.inputs.push_back({"in_frame", socket.path, id});
        Consumer consumer(std::move(cfg), id, delay, *stats);
        return consumer.run();
    };

    if (!producer.start([&] {
            auto cfg = config_for("producer");
            cfg.tick_interval_ms = 1000u / options.fps;
            cfg.max_inflight_per_subscriber = options.max_inflight;
            cfg.outputs.push_back({"raw_frame", socket.path, 0x03u});
            Producer node(std::move(cfg), *stats);
            return node.run();
        }) ||
        !fast.start([&] { return run_reader("reader_fast", 0, 0); }) ||
        !slow.start([&] { return run_reader("reader_slow", 1, options.slow_ms); })) {
        std::perror("fork");
        return result;
    }

    const auto startup_deadline = Clock::now() + 3s;
    while (stats->ready.load(std::memory_order_acquire) != kAllReady) {
        if (Clock::now() >= startup_deadline) {
            std::fputs("Slow consumer scenario startup timed out\n", stderr);
            return result;
        }
        std::this_thread::sleep_for(1ms);
    }

    const auto start = Clock::now();
    const auto end = start + std::chrono::seconds(options.duration_sec);
    auto next_report = start + 1s;
    auto next_sample = std::min(start + 20ms, end);
    stats->start.store(true, std::memory_order_release);
    while (true) {
        std::this_thread::sleep_until(next_sample);
        const auto now = Clock::now();
        const uint32_t free = creator.count_free_slots();
        result.min_free = std::min(result.min_free, free);
        if (report_progress && now >= next_report) {
            const auto elapsed = std::chrono::duration_cast<std::chrono::seconds>(
                next_report - start).count();
            std::printf("[t=%3jd s] free_slots=%2u/16 | min_free=%2u/16 | "
                        "fast_inflight=%u | slow_inflight=%u\n",
                        static_cast<intmax_t>(elapsed), free, result.min_free,
                        creator.count_inflight_slots(0), creator.count_inflight_slots(1));
            std::fflush(stdout);
            next_report += 1s;
        }
        if (now >= end) {
            break;
        }
        next_sample = std::min(next_sample + 20ms, end);
    }

    if (!producer.signal(SIGTERM) || !producer.wait_for_exit(2s) ||
        !producer.exited_successfully()) {
        std::fputs("Producer failed to stop cleanly\n", stderr);
        return result;
    }

    const auto drain_timeout = 2s + std::chrono::milliseconds(
        int64_t{kSlotCount} * options.slow_ms);
    const auto drain_deadline = Clock::now() + drain_timeout;
    while (creator.count_free_slots() != kSlotCount && Clock::now() < drain_deadline) {
        std::this_thread::sleep_for(5ms);
    }

    const bool fast_signalled = fast.signal(SIGTERM);
    const bool slow_signalled = slow.signal(SIGTERM);
    const bool fast_exited = fast.wait_for_exit(2s);
    const bool slow_exited = slow.wait_for_exit(2s);
    result.completed = fast_signalled && slow_signalled && fast_exited && slow_exited &&
                       fast.exited_successfully() && slow.exited_successfully();
    if (fast_exited) {
        result.fast_frames = stats->received[0];
    }
    if (slow_exited) {
        result.slow_frames = stats->received[1];
    }
    result.end_free = creator.count_free_slots();
    result.produced = stats->produced;
    result.pool_full_drops = stats->pool_full_drops;
    result.shed_frames = stats->shed_frames;
    result.rolled_back_sends = stats->rolled_back_sends;
    return result;
}

}  // namespace zeroflow::test_support
