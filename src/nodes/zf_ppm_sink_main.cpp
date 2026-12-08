#include <cinttypes>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <string>
#include <vector>

#include "zeroflow/common/clock.hpp"
#include "zeroflow/core/node_cli.hpp"
#include "zeroflow/core/operator_node.hpp"

using namespace zeroflow::core;
using namespace zeroflow::ipc;

namespace {

class PpmVerifySinkNode final : public OperatorNode {
public:
    PpmVerifySinkNode(NodeRuntimeConfig cfg,
                      std::string output_ppm_path,
                      uint64_t save_frame_idx)
        : OperatorNode(std::move(cfg)),
          output_ppm_path_(std::move(output_ppm_path)),
          save_frame_idx_(save_frame_idx) {}

protected:
    void on_input(const std::string& /*local_port*/,
                  const SlotDescriptor& desc,
                  ReadOnlySlot slot) override {
        ++received_frames_;
        ++window_frames_;

        if (window_start_ns_ == 0) {
            window_start_ns_ = zeroflow::common::now_monotonic_ns();
        }

        if (!saved_ && !output_ppm_path_.empty() && received_frames_ == save_frame_idx_) {
            const PixelFormat fmt = unpack_pixel_format(desc.height_and_fmt);
            const uint32_t width = desc.width;
            const uint32_t desc_height = unpack_height(desc.height_and_fmt);
            const std::size_t row_bytes = static_cast<std::size_t>(width) * 3u;
            if (fmt == PixelFormat::kBgr24 &&
                width > 0 && row_bytes > 0 && (slot.size() % row_bytes) == 0) {
                const uint32_t height = static_cast<uint32_t>(slot.size() / row_bytes);
                if ((desc_height == 0 || (height & 0x0FFFu) == desc_height) &&
                    write_bgr24_as_ppm(output_ppm_path_, slot.data(), width, height)) {
                    saved_ = true;
                    std::printf("[%s] Saved sample frame #%" PRIu64 " (%ux%u BGR24 -> RGB PPM) to '%s'\n",
                                config().node_id.c_str(),
                                received_frames_,
                                width,
                                height,
                                output_ppm_path_.c_str());
                    std::fflush(stdout);
                }
            }
        }

        const uint64_t now_ns = zeroflow::common::now_monotonic_ns();
        if (now_ns - window_start_ns_ >= 1000000000ULL) {
            const double sec = static_cast<double>(now_ns - window_start_ns_) / 1e9;
            std::printf("[%s] recv_fps=%5.2f | total=%" PRIu64 " | last_seq=%" PRIu64 " | bytes=%zu\n",
                        config().node_id.c_str(),
                        static_cast<double>(window_frames_) / sec,
                        received_frames_,
                        desc.frame_seq,
                        slot.size());
            std::fflush(stdout);
            window_frames_ = 0;
            window_start_ns_ = now_ns;
        }
    }

    void on_shutdown() override {
        std::printf("[%s] Stopped | total_received=%" PRIu64 " | ppm_saved=%s\n",
                    config().node_id.c_str(),
                    received_frames_,
                    saved_ ? "yes" : "no");
        std::fflush(stdout);
    }

private:
    static bool write_bgr24_as_ppm(const std::string& path,
                                   const uint8_t* bgr_data,
                                   uint32_t width,
                                   uint32_t height) {
        std::ofstream ofs(path, std::ios::binary | std::ios::trunc);
        if (!ofs.is_open()) {
            return false;
        }
        ofs << "P6\n" << width << " " << height << "\n255\n";

        const std::size_t row_bytes = static_cast<std::size_t>(width) * 3u;
        std::vector<uint8_t> rgb_row(row_bytes);
        for (uint32_t y = 0; y < height; ++y) {
            const uint8_t* src = bgr_data + static_cast<std::size_t>(y) * row_bytes;
            for (uint32_t x = 0; x < width; ++x) {
                const std::size_t off = static_cast<std::size_t>(x) * 3u;
                rgb_row[off + 0] = src[off + 2];  // R
                rgb_row[off + 1] = src[off + 1];  // G
                rgb_row[off + 2] = src[off + 0];  // B
            }
            ofs.write(reinterpret_cast<const char*>(rgb_row.data()),
                      static_cast<std::streamsize>(row_bytes));
        }
        return ofs.good();
    }

    std::string output_ppm_path_;
    uint64_t save_frame_idx_{30};
    bool saved_{false};
    uint64_t received_frames_{0};
    uint64_t window_frames_{0};
    uint64_t window_start_ns_{0};
};

}  // namespace

int main(int argc, char* argv[]) {
    auto cli = parse_node_cli_args(argc, argv);
    if (!cli.ok) {
        std::fprintf(stderr, "[zf_ppm_sink] %s\n", cli.error_msg.c_str());
        return 1;
    }

    std::string save_ppm = "docs/capture_sample_1080p.ppm";
    uint64_t save_frame_idx = 30;

    if (auto it = cli.params.find("save_ppm"); it != cli.params.end()) {
        save_ppm = it->second;
    }
    if (auto it = cli.params.find("save_frame_idx"); it != cli.params.end()) {
        save_frame_idx = static_cast<uint64_t>(std::stoull(it->second));
    }

    PpmVerifySinkNode node(std::move(cli.runtime), std::move(save_ppm), save_frame_idx);
    return node.run();
}
