#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT_DIR"

# 默认参数：60 分钟正式混沌压测（可用命令行参数覆盖做短时冒烟）
DURATION_SEC=3600
KILL_MIN_SEC=180
KILL_MAX_SEC=300
SAMPLE_SEC=10
BIN_DIR="./build-release"
OUT_PREFIX="docs/chaos_60min"

while [[ $# -gt 0 ]]; do
    case "$1" in
        --duration-sec) DURATION_SEC="$2"; shift 2 ;;
        --kill-min-sec) KILL_MIN_SEC="$2"; shift 2 ;;
        --kill-max-sec) KILL_MAX_SEC="$2"; shift 2 ;;
        --sample-sec)   SAMPLE_SEC="$2"; shift 2 ;;
        --bin-dir)      BIN_DIR="$2"; shift 2 ;;
        --out-prefix)   OUT_PREFIX="$2"; shift 2 ;;
        *)
            echo "Usage: $0 [--duration-sec 3600] [--kill-min-sec 180] [--kill-max-sec 300] [--sample-sec 10] [--bin-dir ./build-release] [--out-prefix docs/chaos_60min]"
            exit 1
            ;;
    esac
done

mkdir -p "$(dirname "$OUT_PREFIX")"
METRICS_CSV="${OUT_PREFIX}_metrics.csv"
EVENTS_CSV="${OUT_PREFIX}_events.csv"
TMP_YAML="/tmp/zf_chaos_runtime_$$.yaml"
MARKER_A="/tmp/zf_chaos_reader_a_first_frame_$$.txt"
MARKER_B="/tmp/zf_chaos_reader_b_first_frame_$$.txt"

COORD_PID=""

cleanup() {
    if [[ -n "$COORD_PID" ]] && kill -0 "$COORD_PID" 2>/dev/null; then
        kill -TERM "$COORD_PID" 2>/dev/null || true
        wait "$COORD_PID" 2>/dev/null || true
    fi
    rm -f "$TMP_YAML" "$MARKER_A" "$MARKER_B" "${MARKER_A}.tmp."* "${MARKER_B}.tmp."*
}
trap cleanup EXIT INT TERM

# 动态生成运行期 YAML，避免硬编码 build-release / build-valgrind 路径
cat << EOF > "$TMP_YAML"
pipeline_name: chaos_1w2r_$$

shm_pool:
  pool_name: zeroflow_chaos_$$
  slot_count: 16
  slot_size_mb: 2

nodes:
  - id: dummy_source
    executable: ${BIN_DIR}/zf_dummy_source
    restart_policy: always
    outputs:
      - raw_frame
    params:
      fps: "30"
      payload_bytes: "65536"

  - id: reader_a
    executable: ${BIN_DIR}/zf_dummy_sink
    restart_policy: always
    inputs:
      in_frame: dummy_source/raw_frame
    outputs: []
    params:
      first_frame_file: "${MARKER_A}"

  - id: reader_b
    executable: ${BIN_DIR}/zf_dummy_sink
    restart_policy: always
    inputs:
      in_frame: dummy_source/raw_frame
    outputs: []
    params:
      first_frame_file: "${MARKER_B}"
EOF

echo "elapsed_sec,role,pid,vm_rss_kb,fd_count" > "$METRICS_CSV"
echo "elapsed_sec,target_node,old_pid,new_pid,recovery_ms,status" > "$EVENTS_CSV"

# 🟡 重点理解下面三个辅助函数：定位子进程、采样 VmRSS/FD、同源时钟精测恢复耗时
monotonic_ns() {
    python3 -c 'import time; print(time.monotonic_ns())'
}

find_node_pid() {
    local node_id="$1"
    local p
    for p in $(pgrep -P "$COORD_PID" 2>/dev/null || true); do
        if [[ -r "/proc/$p/cmdline" ]] && \
           { tr '\0' ' ' < "/proc/$p/cmdline" 2>/dev/null || true; } | grep -Eq -- "--node-id ${node_id}( |$)"; then
            echo "$p"
            return 0
        fi
    done
    return 1
}

sample_metrics() {
    local elapsed="$1"
    local pids="$COORD_PID $(pgrep -P "$COORD_PID" 2>/dev/null || true)"
    local p role rss_kb fd_cnt cmd
    for p in $pids; do
        [[ -r "/proc/$p/status" ]] || continue
        if [[ "$p" == "$COORD_PID" ]]; then
            role="coordinator"
        else
            cmd="$(tr '\0' ' ' < "/proc/$p/cmdline" 2>/dev/null || true)"
            role="$(echo "$cmd" | sed -n 's/.*--node-id \([^ ]*\).*/\1/p')"
            [[ -n "$role" ]] || role="worker"
        fi
        rss_kb="$(awk '/^VmRSS:/ {print $2}' "/proc/$p/status" 2>/dev/null || true)"
        fd_cnt="$({ ls -1 "/proc/$p/fd" 2>/dev/null || true; } | wc -l | tr -d ' ')"
        echo "${elapsed},${role},${p},${rss_kb:-0},${fd_cnt:-0}" >> "$METRICS_CSV"
    done
}

next_kill_interval() {
    if (( KILL_MAX_SEC <= KILL_MIN_SEC )); then
        echo "$KILL_MIN_SEC"
    else
        echo $(( KILL_MIN_SEC + RANDOM % (KILL_MAX_SEC - KILL_MIN_SEC + 1) ))
    fi
}

echo "=== Starting ZeroFlow-Edge Chaos Test ==="
echo "Duration=${DURATION_SEC}s | KillInterval=${KILL_MIN_SEC}~${KILL_MAX_SEC}s | Sample=${SAMPLE_SEC}s | BinDir=${BIN_DIR}"

"${BIN_DIR}/zf_coordinator" --config "$TMP_YAML" > "${OUT_PREFIX}_coordinator.log" 2>&1 &
COORD_PID=$!

# 等待全部 3 个算子就绪
sleep 2
if ! kill -0 "$COORD_PID" 2>/dev/null; then
    echo "[ERROR] Coordinator exited prematurely! Check ${OUT_PREFIX}_coordinator.log"
    exit 1
fi

START_EPOCH="$(date +%s)"
NEXT_SAMPLE_AT=0
NEXT_KILL_AT="$(next_kill_interval)"

while true; do
    NOW_EPOCH="$(date +%s)"
    ELAPSED=$(( NOW_EPOCH - START_EPOCH ))
    if (( ELAPSED >= DURATION_SEC )); then
        break
    fi

    if ! kill -0 "$COORD_PID" 2>/dev/null; then
        echo "[ERROR] Coordinator died unexpectedly at t=${ELAPSED}s"
        exit 1
    fi

    # 周期采集 VmRSS 与打开的 FD 数
    if (( ELAPSED >= NEXT_SAMPLE_AT )); then
        sample_metrics "$ELAPSED"
        NEXT_SAMPLE_AT=$(( ELAPSED + SAMPLE_SEC ))
    fi

    # 到达故障注入时间点：随机挑选 reader_a 或 reader_b 执行 kill -9
    if (( ELAPSED >= NEXT_KILL_AT )); then
        if (( RANDOM % 2 == 0 )); then
            TARGET="reader_a"
            MARKER="$MARKER_A"
        else
            TARGET="reader_b"
            MARKER="$MARKER_B"
        fi

        OLD_PID="$(find_node_pid "$TARGET" || true)"
        if [[ -n "$OLD_PID" ]]; then
            KILL_NS="$(monotonic_ns)"
            kill -9 "$OLD_PID" 2>/dev/null || true

            NEW_PID="-1"
            REC_MS="-1"
            STATUS="TIMEOUT"
            for _ in $(seq 1 150); do
                if [[ -s "$MARKER" ]]; then
                    read -r cur_pid cur_ts < "$MARKER" || true
                    if [[ -n "${cur_pid:-}" && -n "${cur_ts:-}" && "$cur_pid" != "$OLD_PID" ]] && (( cur_ts >= KILL_NS )); then
                        NEW_PID="$cur_pid"
                        REC_MS="$(python3 -c "print(f'{(${cur_ts} - ${KILL_NS}) / 1e6:.1f}')")"
                        STATUS="OK"
                        break
                    fi
                fi
                sleep 0.02
            done

            echo "[t=${ELAPSED}s] kill -9 ${TARGET} (old=${OLD_PID} -> new=${NEW_PID}) | recovery=${REC_MS} ms | ${STATUS}"
            echo "${ELAPSED},${TARGET},${OLD_PID},${NEW_PID},${REC_MS},${STATUS}" >> "$EVENTS_CSV"
        fi

        NEXT_KILL_AT=$(( ELAPSED + $(next_kill_interval) ))
    fi

    sleep 1
done

# 优雅停止 Coordinator 并核查零残留
kill -TERM "$COORD_PID" 2>/dev/null || true
wait "$COORD_PID" 2>/dev/null || true
COORD_PID=""

LEAK_SHM="$(ls /dev/shm/zeroflow_chaos_$$ 2>/dev/null || true)"
LEAK_SOCK="$(ls /tmp/zf_chaos_1w2r_$$_*.sock 2>/dev/null || true)"

echo ""
echo "=== Chaos Test Audit Summary ==="
python3 - "$METRICS_CSV" "$EVENTS_CSV" << 'PY'
import csv, sys
from collections import defaultdict

metrics_path, events_path = sys.argv[1], sys.argv[2]

events = []
with open(events_path) as f:
    for row in csv.DictReader(f):
        events.append(row)

ok_ms = [float(e["recovery_ms"]) for e in events if e["status"] == "OK"]
timeouts = sum(1 for e in events if e["status"] != "OK")
print(f"Total kill -9 injections : {len(events)} (OK={len(ok_ms)}, TIMEOUT={timeouts})")
if ok_ms:
    print(f"Recovery latency (ms)    : min={min(ok_ms):.1f}, avg={sum(ok_ms)/len(ok_ms):.1f}, max={max(ok_ms):.1f}")

series = defaultdict(list)
with open(metrics_path) as f:
    for row in csv.DictReader(f):
        series[row["role"]].append((int(row["elapsed_sec"]), int(row["vm_rss_kb"]), int(row["fd_count"])))

print("\nPer-role VmRSS & FD stability (steady-state skips first 30s if available):")
for role, pts in sorted(series.items()):
    steady = [p for p in pts if p[0] >= 30] or pts
    rss_start, rss_end = steady[0][1], steady[-1][1]
    rss_delta_mb = (rss_end - rss_start) / 1024.0
    fds = [p[2] for p in steady]
    print(f"  {role:14s} | VmRSS: {rss_start} -> {rss_end} kB (delta={rss_delta_mb:+.2f} MB) | FDs: start={fds[0]}, max={max(fds)}, end={fds[-1]}")
PY

if [[ -n "$LEAK_SHM" || -n "$LEAK_SOCK" ]]; then
    echo "[WARN] Leaked IPC artifacts detected: ${LEAK_SHM} ${LEAK_SOCK}"
    exit 2
fi
echo "IPC Cleanup Audit        : PASS (zero leaked SHM or UDS files)"