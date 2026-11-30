#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

A76_CORES="${A76_CORES:-4-7}"
BIN="./build-release/bench_shm_vs_tcp"
OUT_LOG="docs/week1_bench_rk3588.log"

mkdir -p docs

if [[ ! -x "$BIN" ]]; then
    cmake -B build-release -G Ninja -DCMAKE_BUILD_TYPE=Release -DZEROFLOW_ENABLE_ASAN=OFF
    cmake --build build-release --target bench_shm_vs_tcp -j
fi

# 1. CPUFreq Governor 管理：记录原始调度策略并尽量切换至 performance，退出/中断自动恢复
GOV_P4_PATH="/sys/devices/system/cpu/cpufreq/policy4/scaling_governor"
GOV_P6_PATH="/sys/devices/system/cpu/cpufreq/policy6/scaling_governor"

read_governor() {
    local path="$1"
    if [[ -r "$path" ]]; then
        tr -d '[:space:]' < "$path"
    else
        echo "unknown"
    fi
}

set_governor() {
    local path="$1"
    local value="$2"
    [[ -e "$path" ]] || return 1
    if [[ -w "$path" ]]; then
        printf '%s\n' "$value" > "$path" 2>/dev/null
        return $?
    elif sudo -n true 2>/dev/null; then
        printf '%s\n' "$value" | sudo -n tee "$path" >/dev/null 2>&1
        return $?
    fi
    return 1
}

ORIG_GOV_P4="$(read_governor "$GOV_P4_PATH")"
ORIG_GOV_P6="$(read_governor "$GOV_P6_PATH")"
GOV_CHANGED_P4=0
GOV_CHANGED_P6=0
GOV_RESTORED=0

restore_governors() {
    if [[ "$GOV_RESTORED" -eq 1 ]]; then
        return 0
    fi
    GOV_RESTORED=1
    if [[ "$GOV_CHANGED_P4" -eq 1 && "$ORIG_GOV_P4" != "unknown" ]]; then
        if set_governor "$GOV_P4_PATH" "$ORIG_GOV_P4"; then
            echo "[governor] Restored policy4 -> $ORIG_GOV_P4" >&2
        else
            echo "[governor] WARN: Failed to restore policy4 -> $ORIG_GOV_P4" >&2
        fi
    fi
    if [[ "$GOV_CHANGED_P6" -eq 1 && "$ORIG_GOV_P6" != "unknown" ]]; then
        if set_governor "$GOV_P6_PATH" "$ORIG_GOV_P6"; then
            echo "[governor] Restored policy6 -> $ORIG_GOV_P6" >&2
        else
            echo "[governor] WARN: Failed to restore policy6 -> $ORIG_GOV_P6" >&2
        fi
    fi
}

trap restore_governors EXIT INT TERM

if [[ "$ORIG_GOV_P4" != "unknown" && "$ORIG_GOV_P4" != "performance" ]]; then
    if set_governor "$GOV_P4_PATH" "performance"; then
        GOV_CHANGED_P4=1
    fi
fi
if [[ "$ORIG_GOV_P6" != "unknown" && "$ORIG_GOV_P6" != "performance" ]]; then
    if set_governor "$GOV_P6_PATH" "performance"; then
        GOV_CHANGED_P6=1
    fi
fi

ACTIVE_GOV_P4="$(read_governor "$GOV_P4_PATH")"
ACTIVE_GOV_P6="$(read_governor "$GOV_P6_PATH")"

# 2. 动态探测 perf 二进制路径（优先 PATH，其次 /usr/lib/linux-tools* 与 /usr/bin/perf*）
PERF_BIN=""
if command -v perf >/dev/null 2>&1; then
    PERF_BIN="$(command -v perf)"
else
    for candidate in /usr/lib/linux-tools*/perf /usr/bin/perf*; do
        if [[ -x "$candidate" && ( -f "$candidate" || -L "$candidate" ) ]]; then
            PERF_BIN="$candidate"
            break
        fi
    done
fi

# 检测 perf 可用层级：优先硬件+软件全事件，其次仅软件事件，最后回退 /usr/bin/time -v 或裸 taskset
PERF_MODE="none"
if [[ -n "$PERF_BIN" ]]; then
    if "$PERF_BIN" stat -e task-clock,context-switches,cpu-migrations,page-faults,cycles,instructions,cache-references,cache-misses true >/dev/null 2>&1; then
        PERF_MODE="hw"
    elif "$PERF_BIN" stat -e task-clock,context-switches,cpu-migrations,page-faults true >/dev/null 2>&1; then
        PERF_MODE="sw"
    fi
fi

# 3. 检查 GNU time（若缺失则尝试免密 sudo 安装，失败则优雅降级为裸 taskset）
if [[ ! -x /usr/bin/time ]]; then
    if sudo -n true 2>/dev/null; then
        sudo -n apt-get update -qq && sudo -n apt-get install -y -qq time || true
    fi
fi

TIME_BIN=""
if [[ -x /usr/bin/time ]]; then
    TIME_BIN="/usr/bin/time"
fi

run_measured() {
    local title="$1"
    shift
    echo ""
    echo "----------------------------------------------------------------------"
    echo ">>> $title"
    echo "----------------------------------------------------------------------"
    if [[ "$PERF_MODE" == "hw" ]]; then
        "$PERF_BIN" stat -e task-clock,context-switches,cpu-migrations,page-faults,cycles,instructions,cache-references,cache-misses \
            taskset -c "$A76_CORES" "$@" 2>&1
    elif [[ "$PERF_MODE" == "sw" ]]; then
        "$PERF_BIN" stat -e task-clock,context-switches,cpu-migrations,page-faults \
            taskset -c "$A76_CORES" "$@" 2>&1
    elif [[ -n "$TIME_BIN" ]]; then
        "$TIME_BIN" -v taskset -c "$A76_CORES" "$@" 2>&1
    else
        taskset -c "$A76_CORES" "$@" 2>&1
    fi
}

BOARD_MODEL="$(tr -d '\0' < /proc/device-tree/model 2>/dev/null || echo unknown)"

{
    echo "======================================================================"
    echo "ZeroFlow-Edge Week 1 Benchmark Report (RK3588 / Cortex-A76 Pinned)"
    echo "Board     : $BOARD_MODEL"
    echo "Date      : $(date '+%Y-%m-%d %H:%M:%S')"
    echo "Kernel    : $(uname -srm)"
    echo "A76 Cores : $A76_CORES"
    echo "Perf Mode : $PERF_MODE${PERF_BIN:+ (bin=$PERF_BIN)}"
    echo "Time Bin  : ${TIME_BIN:-none}"
    echo "Governor  : policy4=$ACTIVE_GOV_P4 (orig=$ORIG_GOV_P4), policy6=$ACTIVE_GOV_P6 (orig=$ORIG_GOV_P6)"
    echo "======================================================================"

    # 1. 核心稳态对比：1080p30 1写2读 300帧 (10秒满载)
    run_measured "Main Test (1W2R, 300 frames, 1080p30) - SHM + UDS Zero-Copy" \
        "$BIN" --config configs/bench_1080p_shm.yaml --readers 2 --rate-hz 30 --frames 300 --warmup 20

    run_measured "Main Test (1W2R, 300 frames, 1080p30) - TCP Loopback Control" \
        "$BIN" --config configs/bench_1080p_tcp.yaml --readers 2 --rate-hz 30 --frames 300 --warmup 20

    # 2. 扇出扩展性对比：1写1读 / 1写2读 / 1写4读 (各 120 帧)
    for R in 1 2 4; do
        echo ""
        echo ">>> Fan-out Scaling (1W${R}R, 120 frames, 1080p30) - SHM"
        taskset -c "$A76_CORES" "$BIN" --backend shm --readers "$R" --rate-hz 30 --frames 120 --warmup 10

        echo ""
        echo ">>> Fan-out Scaling (1W${R}R, 120 frames, 1080p30) - TCP"
        taskset -c "$A76_CORES" "$BIN" --backend tcp --readers "$R" --rate-hz 30 --frames 120 --warmup 10
    done
} | tee "$OUT_LOG"

echo ""
echo "Saved full benchmark log to: $OUT_LOG"
