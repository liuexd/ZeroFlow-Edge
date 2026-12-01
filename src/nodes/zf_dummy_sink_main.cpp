#include <charconv>
#include <cinttypes>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <string>
#include <unistd.h>
#include <utility>

#include "zeroflow/common/clock.hpp"
#include "zeroflow/common/crc32.hpp"
#include "zeroflow/core/node_cli.hpp"
#include "zeroflow/core/operator_node.hpp"

using namespace zeroflow::core;
using namespace zeroflow::ipc;

namespace {

bool write_first_frame(const std::string& path, uint64_t timestamp_ns) {
    std::string temporary = path + ".tmp.XXXXXX";
    const int fd = mkstemp(temporary.data());
    if (fd < 0) {
        return false;
    }

    std::FILE* file = fdopen(fd, "w");
    if (file == nullptr) {
        close(fd);
        unlink(temporary.c_str());
        return false;
    }

    const bool written = std::fprintf(file, "%jd %" PRIu64 "\n",
                                      static_cast<intmax_t>(getpid()), timestamp_ns) > 0;
    const bool closed = std::fclose(file) == 0;
    if (written && closed && std::rename(temporary.c_str(), path.c_str()) == 0) {
        return true;
    }

    unlink(temporary.c_str());
    return false;
}

class DummySinkNode final : public OperatorNode {
public:
    DummySinkNode(NodeRuntimeConfig cfg,
                  uint32_t delay_ms,
                  std::string first_frame_file)
        : OperatorNode(std::move(cfg)),
          delay_ms_(delay_ms),
          first_frame_file_(std::move(first_frame_file)) {}

protected:
    void on_input(const std::string& local_port,
                  const SlotDescriptor& /*desc*/,
                  ReadOnlySlot slot) override {
        if (slot.size() <= sizeof(uint32_t)) {
            return;
        }
        const std::size_t body_len = slot.size() - sizeof(uint32_t);
        uint32_t expected_crc = 0;
        std::memcpy(&expected_crc, slot.data() + body_len, sizeof(uint32_t));
        if (zeroflow::common::compute_crc32(slot.data(), body_len) != expected_crc) {
            ++crc_errors_;
            return;
        }

        if (!first_frame_recorded_ && !first_frame_file_.empty()) {
            if (first_frame_ns_ == 0) {
                first_frame_ns_ = zeroflow::common::now_monotonic_ns();
            }
            first_frame_recorded_ = write_first_frame(first_frame_file_, first_frame_ns_);
        }

        if (local_port == "in_frame") {
            ++frame_count_;
        } else {
            ++event_count_;
        }

        if (delay_ms_ > 0) {
            usleep(delay_ms_ * 1000u);
        }
    }

    void on_shutdown() override {
        std::printf("[%s] Stopped: frames=%lu, events=%lu, crc_errors=%lu\n",
                    config().node_id.c_str(), frame_count_, event_count_, crc_errors_);
        std::fflush(stdout);
    }

private:
    uint32_t delay_ms_{0};
    std::string first_frame_file_;
    uint64_t first_frame_ns_{0};
    bool first_frame_recorded_{false};
    uint64_t frame_count_{0};
    uint64_t event_count_{0};
    uint64_t crc_errors_{0};
};

}  // namespace

int main(int argc, char* argv[]) {
    auto cli = parse_node_cli_args(argc, argv);
    if (!cli.ok) {
        std::fprintf(stderr, "[zf_dummy_sink] %s\n", cli.error_msg.c_str());
        return 1;
    }

    uint32_t delay_ms = 0;
    if (auto it = cli.params.find("delay_ms"); it != cli.params.end()) {
        const auto& value = it->second;
        const char* end = value.data() + value.size();
        const auto parsed = std::from_chars(value.data(), end, delay_ms);
        if (parsed.ec != std::errc{} || parsed.ptr != end ||
            delay_ms > std::numeric_limits<useconds_t>::max() / 1000u) {
            std::fprintf(stderr, "[zf_dummy_sink] Invalid delay_ms\n");
            return 1;
        }
    }
    std::string first_frame_file;
    if (auto it = cli.params.find("first_frame_file"); it != cli.params.end()) {
        first_frame_file = it->second;
    }

    DummySinkNode node(std::move(cli.runtime), delay_ms, std::move(first_frame_file));
    return node.run();
}
