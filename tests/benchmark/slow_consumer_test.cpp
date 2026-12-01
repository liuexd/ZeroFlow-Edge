#include <charconv>
#include <cinttypes>
#include <cstdio>
#include <string>
#include <string_view>
#include <unistd.h>

#include "../support/slow_consumer_scenario.hpp"

namespace {

int usage(const char* executable) {
    std::fprintf(stderr, "Usage: %s [--duration-sec N] [--slow-ms N] [--fps N] "
                         "[--max-inflight N]\n", executable);
    return 1;
}

}  // namespace

int main(int argc, char* argv[]) {
    zeroflow::test_support::SlowConsumerOptions options;
    for (int i = 1; i < argc; ++i) {
        const std::string_view arg = argv[i];
        uint32_t* value = nullptr;
        if (arg == "--duration-sec") {
            value = &options.duration_sec;
        } else if (arg == "--slow-ms") {
            value = &options.slow_ms;
        } else if (arg == "--fps") {
            value = &options.fps;
        } else if (arg == "--max-inflight") {
            value = &options.max_inflight;
        }
        if (value == nullptr || ++i == argc) {
            return usage(argv[0]);
        }
        const std::string_view input = argv[i];
        const auto parsed = std::from_chars(input.begin(), input.end(), *value);
        if (parsed.ec != std::errc{} || parsed.ptr != input.end()) {
            return usage(argv[0]);
        }
    }
    if (options.duration_sec == 0 || options.fps == 0 || options.fps > 1000) {
        return usage(argv[0]);
    }

    std::printf("=== Slow Consumer Isolation (%u s | %u FPS | slow=%u ms | max_inflight=%u) ===\n",
                options.duration_sec, options.fps, options.slow_ms, options.max_inflight);
    std::fflush(stdout);
    const auto result = zeroflow::test_support::run_slow_consumer(
        options, "slow_test_" + std::to_string(getpid()), true);
    std::printf("=== Audit: min_free=%u/16 | fast_frames=%" PRIu64 " | slow_frames=%" PRIu64
                " | pool_full_drops=%" PRIu64 " | end_free=%u/16 ===\n",
                result.min_free, result.fast_frames, result.slow_frames,
                result.pool_full_drops, result.end_free);
    std::printf("Produced=%" PRIu64 " | shed_slow_sub=%" PRIu64 " | rolled_back_sends=%" PRIu64
                "\n", result.produced, result.shed_frames, result.rolled_back_sends);
    return result.completed && result.min_free >= 12 && result.end_free == 16 ? 0 : 1;
}
