#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <numeric>
#include <poll.h>
#include <string>
#include <sys/resource.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>
#include <vector>

#include "zeroflow/common/clock.hpp"
#include "zeroflow/core/pipeline_config.hpp"
#include "zeroflow/ipc/shm_arena.hpp"
#include "zeroflow/ipc/tcp_transport.hpp"
#include "zeroflow/ipc/uds_channel.hpp"

using namespace zeroflow::core;
using namespace zeroflow::ipc;

namespace {

struct BenchParams {
    TransportBackend backend{TransportBackend::kShm};
    std::string pool_name{"zf_bench_pool"};
    uint32_t slot_count{16};
    uint32_t slot_size_mb{8};
    uint32_t readers{2};
    uint32_t width{1920};
    uint32_t height{1080};
    uint32_t rate_hz{30};
    uint32_t frames{150};
    uint32_t warmup_frames{10};
};

struct FrameStamp {
    uint64_t frame_seq;
    uint64_t send_ts_ns;
};

double get_process_cpu_ms() noexcept {
    struct rusage ru {};
    if (getrusage(RUSAGE_SELF, &ru) != 0) {
        return 0.0;
    }
    const double user_ms =
        static_cast<double>(ru.ru_utime.tv_sec) * 1000.0 +
        static_cast<double>(ru.ru_utime.tv_usec) / 1000.0;
    const double sys_ms =
        static_cast<double>(ru.ru_stime.tv_sec) * 1000.0 +
        static_cast<double>(ru.ru_stime.tv_usec) / 1000.0;
    return user_ms + sys_ms;
}

void print_latency_stats(const char* tag,
                         uint32_t reader_id,
                         std::vector<uint64_t>& latencies_ns,
                         uint64_t checksum_acc,
                         double cpu_ms) {
    if (latencies_ns.empty()) {
        std::printf("[%s Reader %u] No frames measured!\n", tag, reader_id);
        return;
    }

    std::sort(latencies_ns.begin(), latencies_ns.end());
    const std::size_t n = latencies_ns.size();
    const auto pct = [&](double p) -> double {
        const std::size_t idx =
            std::min(n - 1, static_cast<std::size_t>(p * static_cast<double>(n - 1)));
        return static_cast<double>(latencies_ns[idx]) / 1000.0;
    };

    const double sum_ns =
        std::accumulate(latencies_ns.begin(), latencies_ns.end(), 0.0);
    const double avg_us = (sum_ns / static_cast<double>(n)) / 1000.0;
    const double max_us = static_cast<double>(latencies_ns.back()) / 1000.0;

    std::printf("[%s Reader %u] frames=%zu | P50=%7.1f us | P95=%7.1f us | "
                "P99=%7.1f us | Avg=%7.1f us | Max=%7.1f us | CPU=%.1f ms | chk=0x%lx\n",
                tag,
                reader_id,
                n,
                pct(0.50),
                pct(0.95),
                pct(0.99),
                avg_us,
                max_us,
                cpu_ms,
                checksum_acc);
    std::fflush(stdout);
}

void sleep_until_ns(uint64_t target_ns) noexcept {
    struct timespec ts {};
    ts.tv_sec = static_cast<time_t>(target_ns / 1000000000ULL);
    ts.tv_nsec = static_cast<long>(target_ns % 1000000000ULL);
    while (clock_nanosleep(CLOCK_MONOTONIC, TIMER_ABSTIME, &ts, nullptr) == EINTR) {
    }
}

int run_shm_reader(const std::string& pool_name,
                   const std::string& sock_path,
                   uint32_t sub_id,
                   const BenchParams& p) {
    PosixShmArena consumer(pool_name, ArenaRole::kConsumer);
    if (!consumer.init()) {
        std::fprintf(stderr, "[SHM Reader %u] Failed to init ShmArena\n", sub_id);
        return 1;
    }

    UdsSubscriberPort sub(sock_path);
    if (!sub.connect_with_retry(3000, 5, sub_id)) {
        std::fprintf(stderr, "[SHM Reader %u] Failed to connect UDS\n", sub_id);
        return 2;
    }

    std::vector<uint64_t> latencies_ns;
    latencies_ns.reserve(p.frames);

    uint64_t received = 0;
    uint64_t checksum_acc = 0;
    struct pollfd pfd {};
    pfd.fd = sub.fd();
    pfd.events = POLLIN;

    while (true) {
        const int rc = poll(&pfd, 1, 5000);
        if (rc <= 0) {
            if (rc < 0 && errno == EINTR) continue;
            break;
        }

        bool peer_closed = false;
        while (true) {
            SlotDescriptor desc{};
            const auto st = sub.recv_descriptor(desc);
            if (st == RecvStatus::kWouldBlock) {
                break;
            }
            if (st != RecvStatus::kOk) {
                peer_closed = true;
                break;
            }

            auto slot = consumer.acquire_slot(desc, sub_id);
            if (!slot.has_value() || slot->size() < sizeof(FrameStamp)) {
                continue;
            }

            FrameStamp stamp{};
            std::memcpy(&stamp, slot->data(), sizeof(stamp));
            const uint8_t tail_byte = slot->data()[slot->size() - 1];
            const uint64_t recv_ns = zeroflow::common::now_monotonic_ns();

            checksum_acc += stamp.frame_seq + tail_byte;
            ++received;
            if (received > p.warmup_frames && recv_ns >= stamp.send_ts_ns) {
                latencies_ns.push_back(recv_ns - stamp.send_ts_ns);
            }
        }
        if (peer_closed) {
            break;
        }
    }

    print_latency_stats("SHM", sub_id, latencies_ns, checksum_acc, get_process_cpu_ms());
    return (received >= p.frames) ? 0 : 3;
}

int run_shm_benchmark(const BenchParams& p) {
    const std::string tag = std::to_string(getpid());
    const std::string pool = p.pool_name + "_" + tag;
    const std::string sock_path = make_port_socket_path("bench_" + tag, "pub", "raw_frame");
    const std::size_t payload_bytes =
        static_cast<std::size_t>(p.width) * p.height * 3u;
    const std::size_t slot_bytes =
        static_cast<std::size_t>(p.slot_size_mb) * 1024u * 1024u;

    if (payload_bytes > slot_bytes) {
        std::fprintf(stderr, "Frame size (%zu) exceeds slot capacity (%zu)\n",
                     payload_bytes, slot_bytes);
        return 1;
    }

    PosixShmArena creator(pool, ArenaRole::kCreator, p.slot_count, slot_bytes);
    if (!creator.init()) {
        std::fprintf(stderr, "Failed to create SHM pool\n");
        return 1;
    }

    UdsPublisherPort pub(sock_path);
    if (!pub.bind_and_listen()) {
        std::fprintf(stderr, "Failed to bind UDS socket\n");
        return 1;
    }

    std::vector<pid_t> reader_pids;
    for (uint32_t r = 0; r < p.readers; ++r) {
        const pid_t pid = fork();
        if (pid == 0) {
            _exit(run_shm_reader(pool, sock_path, r, p));
        }
        reader_pids.push_back(pid);
    }

    uint32_t wait_ms = 0;
    while (pub.client_count() < p.readers && wait_ms < 3000) {
        pub.accept_pending_clients();
        usleep(5000);
        wait_ms += 5;
    }
    if (pub.client_count() < p.readers) {
        std::fprintf(stderr, "[SHM Writer] Timeout waiting for readers\n");
        return 2;
    }

    PosixShmArena producer(pool, ArenaRole::kProducer);
    if (!producer.init()) {
        return 2;
    }

    std::vector<uint8_t> source_frame(payload_bytes, 0x5A);
    const uint32_t total_frames = p.warmup_frames + p.frames;
    const uint32_t sub_mask = (1u << p.readers) - 1u;
    const uint64_t interval_ns = 1000000000ULL / p.rate_hz;

    uint64_t dropped = 0;
    uint64_t next_ns = zeroflow::common::now_monotonic_ns();
    const uint64_t start_ns = next_ns;

    for (uint32_t seq = 1; seq <= total_frames; ++seq) {
        auto wslot = producer.allocate_slot();
        if (!wslot.has_value()) {
            ++dropped;
        } else {
            std::memcpy(wslot->data, source_frame.data(), payload_bytes);
            wslot->data[payload_bytes - 1] = static_cast<uint8_t>(seq & 0xFFu);

            FrameStamp stamp{seq, zeroflow::common::now_monotonic_ns()};
            std::memcpy(wslot->data, &stamp, sizeof(stamp));

            auto desc = producer.commit_slot(wslot->slot_index,
                                             static_cast<uint32_t>(payload_bytes),
                                             sub_mask,
                                             seq,
                                             stamp.send_ts_ns / 1000ULL,
                                             static_cast<uint16_t>(p.width),
                                             static_cast<uint16_t>(p.height),
                                             PixelFormat::kBgr24);
            if (desc.has_value()) {
                const uint32_t delivered_mask = pub.broadcast(*desc, sub_mask);
                const uint32_t failed_mask = sub_mask & ~delivered_mask;
                for (uint32_t sub_id = 0; sub_id < kMaxSubscribersPerPort; ++sub_id) {
                    if ((failed_mask & (1u << sub_id)) != 0) {
                        producer.release_slot(wslot->slot_index, sub_id);
                    }
                }
            }
        }
        next_ns += interval_ns;
        sleep_until_ns(next_ns);
    }

    const double wall_sec =
        static_cast<double>(zeroflow::common::now_monotonic_ns() - start_ns) / 1e9;
    std::printf("[SHM Writer]   sent=%u (warmup=%u) | dropped=%lu | wall=%.2fs | CPU=%.1f ms\n",
                total_frames, p.warmup_frames, dropped, wall_sec, get_process_cpu_ms());
    std::fflush(stdout);

    pub.close_all();

    bool ok = true;
    for (pid_t pid : reader_pids) {
        int status = 0;
        waitpid(pid, &status, 0);
        if (!WIFEXITED(status) || WEXITSTATUS(status) != 0) {
            ok = false;
        }
    }

    uint32_t leaked = 0;
    for (uint32_t i = 0; i < creator.slot_count(); ++i) {
        if (creator.slot_meta_array()[i].ref_count.load() != 0) {
            ++leaked;
        }
    }
    std::printf("[SHM Audit]    leaked_slots=%u / %u\n", leaked, creator.slot_count());
    return (ok && leaked == 0) ? 0 : 1;
}

int run_tcp_reader(uint16_t port, uint32_t reader_id, const BenchParams& p) {
    TcpSubscriber sub("127.0.0.1", port);
    if (!sub.connect_with_retry(3000, 5)) {
        std::fprintf(stderr, "[TCP Reader %u] Failed to connect TCP\n", reader_id);
        return 1;
    }

    const std::size_t payload_bytes =
        static_cast<std::size_t>(p.width) * p.height * 3u;
    std::vector<uint8_t> reusable_buf;
    reusable_buf.reserve(payload_bytes);

    std::vector<uint64_t> latencies_ns;
    latencies_ns.reserve(p.frames);

    uint64_t received = 0;
    uint64_t checksum_acc = 0;

    while (true) {
        SlotDescriptor hdr{};
        const auto st = sub.recv_frame(hdr, reusable_buf);
        if (st != TcpRecvStatus::kOk) {
            break;
        }
        if (reusable_buf.size() < sizeof(FrameStamp)) {
            continue;
        }

        FrameStamp stamp{};
        std::memcpy(&stamp, reusable_buf.data(), sizeof(stamp));
        const uint8_t tail_byte = reusable_buf.back();
        const uint64_t recv_ns = zeroflow::common::now_monotonic_ns();

        checksum_acc += stamp.frame_seq + tail_byte;
        ++received;
        if (received > p.warmup_frames && recv_ns >= stamp.send_ts_ns) {
            latencies_ns.push_back(recv_ns - stamp.send_ts_ns);
        }
    }

    print_latency_stats("TCP", reader_id, latencies_ns, checksum_acc, get_process_cpu_ms());
    return (received >= p.frames) ? 0 : 2;
}

int run_tcp_benchmark(const BenchParams& p) {
    TcpPublisher pub(0);
    if (!pub.bind_and_listen()) {
        std::fprintf(stderr, "Failed to bind TCP listener\n");
        return 1;
    }
    const uint16_t port = pub.bound_port();

    std::vector<pid_t> reader_pids;
    for (uint32_t r = 0; r < p.readers; ++r) {
        const pid_t pid = fork();
        if (pid == 0) {
            _exit(run_tcp_reader(port, r, p));
        }
        reader_pids.push_back(pid);
    }

    if (!pub.accept_clients(p.readers, 3000)) {
        std::fprintf(stderr, "[TCP Writer] Timeout waiting for readers\n");
        return 2;
    }

    const std::size_t payload_bytes =
        static_cast<std::size_t>(p.width) * p.height * 3u;
    std::vector<uint8_t> source_frame(payload_bytes, 0x5A);
    std::vector<uint8_t> tx_frame(payload_bytes, 0x00);

    const uint32_t total_frames = p.warmup_frames + p.frames;
    const uint64_t interval_ns = 1000000000ULL / p.rate_hz;

    uint64_t next_ns = zeroflow::common::now_monotonic_ns();
    const uint64_t start_ns = next_ns;

    for (uint32_t seq = 1; seq <= total_frames; ++seq) {
        std::memcpy(tx_frame.data(), source_frame.data(), payload_bytes);
        tx_frame[payload_bytes - 1] = static_cast<uint8_t>(seq & 0xFFu);

        FrameStamp stamp{seq, zeroflow::common::now_monotonic_ns()};
        std::memcpy(tx_frame.data(), &stamp, sizeof(stamp));

        SlotDescriptor hdr{};
        hdr.frame_seq = seq;
        hdr.timestamp_us = stamp.send_ts_ns / 1000ULL;
        hdr.payload_bytes = static_cast<uint32_t>(payload_bytes);
        hdr.width = static_cast<uint16_t>(p.width);
        hdr.height_and_fmt = pack_height_and_fmt(static_cast<uint16_t>(p.height),
                                                 PixelFormat::kBgr24);

        pub.broadcast_frame(hdr, tx_frame.data(), tx_frame.size());

        next_ns += interval_ns;
        sleep_until_ns(next_ns);
    }

    const double wall_sec =
        static_cast<double>(zeroflow::common::now_monotonic_ns() - start_ns) / 1e9;
    std::printf("[TCP Writer]   sent=%u (warmup=%u) | wall=%.2fs | CPU=%.1f ms\n",
                total_frames, p.warmup_frames, wall_sec, get_process_cpu_ms());
    std::fflush(stdout);

    pub.close_all();

    bool ok = true;
    for (pid_t pid : reader_pids) {
        int status = 0;
        waitpid(pid, &status, 0);
        if (!WIFEXITED(status) || WEXITSTATUS(status) != 0) {
            ok = false;
        }
    }
    return ok ? 0 : 1;
}

}  // namespace

int main(int argc, char* argv[]) {
    BenchParams p;

    for (int i = 1; i < argc; ++i) {
        const std::string arg = argv[i];
        if (arg == "--config" && i + 1 < argc) {
            auto parsed = load_pipeline_config_from_file(argv[++i]);
            if (!parsed.ok) {
                std::cerr << "[CONFIG ERROR] " << parsed.error_msg << "\n";
                return 1;
            }
            p.backend = parsed.config.transport;
            p.pool_name = parsed.config.shm_pool.pool_name;
            p.slot_count = parsed.config.shm_pool.slot_count;
            p.slot_size_mb = parsed.config.shm_pool.slot_size_mb;
        } else if (arg == "--backend" && i + 1 < argc) {
            const std::string b = argv[++i];
            if (b == "shm") {
                p.backend = TransportBackend::kShm;
            } else if (b == "tcp") {
                p.backend = TransportBackend::kTcp;
            } else {
                std::cerr << "Invalid --backend: " << b << "\n";
                return 1;
            }
        } else if (arg == "--readers" && i + 1 < argc) {
            p.readers = static_cast<uint32_t>(std::stoul(argv[++i]));
        } else if (arg == "--rate-hz" && i + 1 < argc) {
            p.rate_hz = static_cast<uint32_t>(std::stoul(argv[++i]));
        } else if (arg == "--frames" && i + 1 < argc) {
            p.frames = static_cast<uint32_t>(std::stoul(argv[++i]));
        } else if (arg == "--warmup" && i + 1 < argc) {
            p.warmup_frames = static_cast<uint32_t>(std::stoul(argv[++i]));
        } else {
            std::cerr << "Usage: " << argv[0]
                      << " [--config <yaml>] [--backend shm|tcp] [--readers 2]"
                      << " [--rate-hz 30] [--frames 150]\n";
            return 1;
        }
    }

    const double frame_mb =
        static_cast<double>(static_cast<std::size_t>(p.width) * p.height * 3u) / 1e6;
    std::printf("=== ZeroFlow-Edge Transport Benchmark (%s) ===\n",
                p.backend == TransportBackend::kShm ? "SHM + UDS Zero-Copy"
                                                    : "TCP Loopback Control Group");
    std::printf("Topology: 1 Writer -> %u Readers | Frame: %ux%u BGR24 (%.2f MB) | "
                "Rate: %u Hz | Measured: %u frames\n",
                p.readers, p.width, p.height, frame_mb, p.rate_hz, p.frames);
    std::fflush(stdout);

    return (p.backend == TransportBackend::kShm) ? run_shm_benchmark(p)
                                                 : run_tcp_benchmark(p);
}
