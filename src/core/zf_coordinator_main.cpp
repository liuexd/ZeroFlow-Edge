#include <charconv>
#include <iostream>
#include <limits>
#include <string>
#include <string_view>
#include <utility>

#include "zeroflow/core/coordinator.hpp"
#include "zeroflow/core/pipeline_config.hpp"

namespace {

int usage(const char* executable) {
    std::cerr << "Usage: " << executable
              << " [--config] <pipeline_config.yaml> [--duration-sec <N>]\n";
    return 1;
}

}  // namespace

int main(int argc, char* argv[]) {
    std::string yaml_path;
    zeroflow::core::CoordinatorOptions opts;

    for (int i = 1; i < argc; ++i) {
        const std::string_view arg = argv[i];
        if (arg == "--config" || arg == "-c") {
            if (++i == argc || !yaml_path.empty()) {
                return usage(argv[0]);
            }
            yaml_path = argv[i];
        } else if (arg == "--duration-sec") {
            if (++i == argc) {
                return usage(argv[0]);
            }
            const std::string_view value = argv[i];
            uint32_t seconds = 0;
            const auto parsed = std::from_chars(value.begin(), value.end(), seconds);
            if (parsed.ec != std::errc{} || parsed.ptr != value.end() ||
                seconds > std::numeric_limits<uint32_t>::max() / 1000u) {
                return usage(argv[0]);
            }
            opts.max_run_duration_ms = seconds * 1000u;
        } else if (!arg.empty() && arg.front() != '-' && yaml_path.empty()) {
            yaml_path = arg;
        } else {
            return usage(argv[0]);
        }
    }

    if (yaml_path.empty()) {
        return usage(argv[0]);
    }

    auto parse_res = zeroflow::core::load_pipeline_config_from_file(yaml_path);
    if (!parse_res.ok) {
        std::cerr << "[CONFIG ERROR] " << parse_res.error_msg << "\n";
        return 2;
    }

    zeroflow::core::Coordinator coordinator(std::move(parse_res.config), opts);
    return coordinator.run();
}
