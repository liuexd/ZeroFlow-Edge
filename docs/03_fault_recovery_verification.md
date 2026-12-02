# 03. ZeroFlow-Edge 容错自愈与零泄漏验证报告（Day 9）

> **验收日期**：2026-12-02  
> **验收环境**：野火 EmbedFire LubanCat-5（Rockchip RK3588，4×Cortex-A76 + 4×Cortex-A55，8GB RAM，Ubuntu 22.04.5 LTS / `Linux 6.1.75 aarch64`）  
> **基线代码**：`8daebe5` + Day 9 `UniqueFd` RAII 改造（`Coordinator` & `OperatorNode`）与 `run_chaos_60min.sh`  
> **对照规划**：[02_第二周_Day8-Day14_容错自愈与流媒体闭环.md](../plan/02_第二周_Day8-Day14_容错自愈与流媒体闭环.md)（Day 9 验收标准）

---

## 一、总体结论与门禁核对

| Day 9 验收门禁项 | 目标要求 | 本次实测结果 | 状态 |
| :--- | :--- | :--- | :---: |
| **CTest 全量单测（ASan + UBSan）** | 全部通过、无 Sanitizer 告警 | **7/7 通过**（总耗时 `41.16 s`），IPC 零残留 | ✅ PASS |
| **Valgrind 内存与 FD 零泄漏审计** | `definitely lost: 0 bytes`、0 泄漏句柄 | **4/4 进程均为 `0 bytes in 0 blocks`、`0 errors`、`3 open (3 std)`** | ✅ PASS |
| **60 分钟混沌 `kill -9` 压测** | 强杀 `>= 10` 次、自愈 `< 1.5 s`、稳态 `VmRSS` 增长 `0 MB` | **强杀 `14` 次（`14/14 OK`），最大恢复耗时 `94.6 ms`（均值 `83.1 ms`），稳态 `VmRSS` 增量 `0.00 MB`、FD 恒定** | ✅ PASS |
| **IPC 资源退出清理审计** | `/dev/shm` 与 `/tmp/*.sock` 零残留 | `PASS (zero leaked SHM or UDS files)` | ✅ PASS |

---

## 二、CTest 全量单元测试（Debug + ASan/UBSan）

在板端 `build/` 目录执行：

```bash
ctest --test-dir build --output-on-failure
```

| 序号 | 测试用例 | 耗时 | 结果 |
| :---: | :--- | :---: | :---: |
| 1 | `Day1ContractsTest` | `4.20 s` | Passed |
| 2 | `DagParserTest` | `4.27 s` | Passed |
| 3 | `ShmAllocatorTest` | `4.86 s` | Passed |
| 4 | `UdsNodeTest` | `4.25 s` | Passed |
| 5 | `CoordinatorE2ETest` | `8.10 s` | Passed |
| 6 | `TcpTransportTest` | `4.34 s` | Passed |
| 7 | `Day8FaultIsolationTest` | `11.11 s` | Passed |

- **汇总**：`100% tests passed, 0 tests failed out of 7`（总耗时 `41.16 sec`），测试后核查 `/dev/shm/zeroflow_*` 与 `/tmp/zf_*.sock` 均为 `CLEAN`。

---

## 三、60 秒 Valgrind 内存与文件描述符零泄漏审计

使用关闭 ASan 的 `build-valgrind/`（`RelWithDebInfo`）运行菱形拓扑 `configs/dummy_diamond_dag.yaml` 60 秒后发送 `SIGINT` 优雅退出，完整审计日志位于板端 `docs/day9_valgrind_audit.log`：

```bash
sed 's#\./build/#./build-valgrind/#g' configs/dummy_diamond_dag.yaml > /tmp/valgrind_diamond.yaml
timeout -s INT 60s valgrind \
  --leak-check=full \
  --show-leak-kinds=definite,indirect \
  --track-fds=yes \
  --trace-children=yes \
  ./build-valgrind/zf_coordinator --config /tmp/valgrind_diamond.yaml \
  > docs/day9_valgrind_audit.log 2>&1 || true
```

### 逐进程 Valgrind 审计结果

| 进程 | PID | 堆分配 / 释放次数（累计字节） | 退出时残留内存 | Valgrind 错误 | 退出时打开 FD | 业务运行统计 |
| :--- | :---: | :---: | :---: | :---: | :---: | :--- |
| `zf_coordinator` | `1725` | `979 allocs, 979 frees` (`165,598 B`) | `0 bytes in 0 blocks` | `0 errors` | `3 open (3 std)` | 正常收割 3 个子进程并清理 SHM/UDS |
| `zf_dummy_source` | `1730` | `22 allocs, 22 frees` (`143,491 B`) | `0 bytes in 0 blocks` | `0 errors` | `3 open (3 std)` | `published=3587, dropped=0` |
| `zf_dummy_transform` | `1734` | `25 allocs, 25 frees` (`78,203 B`) | `0 bytes in 0 blocks` | `0 errors` | `3 open (3 std)` | `processed=3587, crc_errors=0` |
| `zf_dummy_sink` | `1735` | `25 allocs, 25 frees` (`78,199 B`) | `0 bytes in 0 blocks` | `0 errors` | `3 open (3 std)` | `frames=3544, events=3484, crc_errors=0` |

- **结论**：父子共 4 个进程全部满足 `All heap blocks were freed -- no leaks are possible`、`ERROR SUMMARY: 0 errors`，且因 `UniqueFd` 与 `*_CLOEXEC` 隔离生效，子进程与父进程退出时均仅余标准 `0/1/2` 三个文件描述符，无任何 `epoll` / `timerfd` / `signalfd` / `UDS` / `SHM` 句柄泄漏。

---

## 四、60 分钟混沌故障注入压测（`run_chaos_60min.sh`）

### 4.1 压测配置
- **拓扑与二进制**：1W2R（`dummy_source` 30 FPS / 64 KB 负载 $\to$ `reader_a` + `reader_b`，共享内存池 `16 × 2 MB`，`./build-release`）
- **运行参数**：`Duration=3600s | KillInterval=180~300s | Sample=10s`（共采集 `360` 个时间点、`1,440` 条样本）
- **原始日志**：板端 `docs/chaos_60min_run.log`、`docs/chaos_60min_events.csv`、`docs/chaos_60min_metrics.csv`、`docs/chaos_60min_coordinator.log`

### 4.2 14 次随机 `kill -9` 自愈耗时明细

- **注入总次数**：**`14` 次**（`reader_a` 6 次、`reader_b` 8 次），**`OK=14, TIMEOUT=0`**
- **恢复延迟统计（`CLOCK_MONOTONIC`，发出 `kill -9` $\to$ 新 PID 收到首帧并通过 CRC32 校验）**：
  - 最小恢复耗时：**`73.1 ms`**
  - 平均恢复耗时：**`83.1 ms`**
  - 最大恢复耗时：**`94.6 ms`**（远低于 `1500 ms` 验收红线）

| 序号 | 注入时刻 (`elapsed_sec`) | 目标节点 | 旧 PID $\to$ 新 PID | 恢复耗时 (`ms`) | 状态 | 备注（Coordinator 日志） |
| :---: | :---: | :--- | :---: | :---: | :---: | :--- |
| 1 | `278 s` | `reader_a` | `3858 -> 10581` | `91.1` | `OK` | 50ms 退避热拉起恢复 |
| 2 | `562 s` | `reader_b` | `3859 -> 17456` | `73.8` | `OK` | 命中在途帧并主动回收 1 个孤儿槽位引用 |
| 3 | `853 s` | `reader_b` | `17456 -> 24442` | `94.6` | `OK` | — |
| 4 | `1085 s` | `reader_b` | `24442 -> 30022` | `79.8` | `OK` | — |
| 5 | `1354 s` | `reader_b` | `30022 -> 36437` | `86.0` | `OK` | — |
| 6 | `1639 s` | `reader_b` | `36437 -> 43344` | `73.1` | `OK` | 命中在途帧并主动回收 1 个孤儿槽位引用 |
| 7 | `1926 s` | `reader_b` | `43344 -> 50203` | `78.6` | `OK` | — |
| 8 | `2129 s` | `reader_a` | `10581 -> 55115` | `94.0` | `OK` | — |
| 9 | `2404 s` | `reader_b` | `50203 -> 61710` | `94.3` | `OK` | — |
| 10 | `2585 s` | `reader_a` | `55115 -> 66072` | `76.5` | `OK` | — |
| 11 | `2864 s` | `reader_b` | `61710 -> 72797` | `79.7` | `OK` | — |
| 12 | `3129 s` | `reader_a` | `66072 -> 79186` | `74.8` | `OK` | — |
| 13 | `3339 s` | `reader_a` | `79186 -> 84240` | `94.2` | `OK` | — |
| 14 | `3583 s` | `reader_a` | `84240 -> 90111` | `73.1` | `OK` | — |

### 4.3 流水线连续性与零丢帧核验
- **上游 `dummy_source` 全程零中断运行 60 分钟**：停机打印 `published=109149, dropped=0`（池满丢帧为 **0**）。
- **孤儿槽位回收生效**：在 `t=562s`（`PID 3859`）与 `t=1639s`（`PID 36437`）强杀恰好命中在途未释放帧时，`Coordinator` 准确触发 `Reclaimed 1 orphan slot ref(s)` 按位剥离引用，未造成共享内存池饥饿或旁路阻塞。
- **数据完整性**：停机前最终存活消费端均保持 `crc_errors=0`（`reader_a` 末次拉起 `frames=502`，`reader_b` 末次拉起 `frames=22298`）。

### 4.4 稳态内存（`VmRSS`）与文件描述符（`FD`）稳定性

自动跳过前 30 秒冷启动预热期，统计剩余 **`357` 个稳态采样点**：

| 进程角色 | 稳态样本数 | `VmRSS` 起点 $\to$ 终点 (`kB`) | `VmRSS` 区间 (`min ~ max kB`) | 稳态净增量 | `FD` (`start / min / max / end`) |
| :--- | :---: | :---: | :---: | :---: | :---: |
| `coordinator` | `357` | `3472 -> 3476` | `3472 ~ 3476` | **`+0.004 MB`（`0.00 MB`）** | `5 / 5 / 5 / 5` |
| `dummy_source` | `357` | `3336 -> 3336` | `3336 ~ 3336` | **`0.000 MB`** | `9 / 9 / 9 / 9` |
| `reader_a` | `357` | `1676 -> 1672` | `1664 ~ 1676` | **`-0.004 MB`（`0.00 MB`）** | `6 / 6 / 6 / 6` |
| `reader_b` | `357` | `1668 -> 1672` | `1660 ~ 1676` | **`+0.004 MB`（`0.00 MB`）** | `6 / 6 / 6 / 6` |

#### 每 10 分钟采样趋势切片（`VmRSS / FD`）

| 运行时刻 | `coordinator` | `dummy_source` | `reader_a` | `reader_b` |
| :---: | :---: | :---: | :---: | :---: |
| `t = 0 s` | `3472 kB / 5 fd` | `3336 kB / 9 fd` | `1676 kB / 6 fd` | `1668 kB / 6 fd` |
| `t = 601 s` | `3472 kB / 5 fd` | `3336 kB / 9 fd` | `1676 kB / 6 fd` | `1672 kB / 6 fd` |
| `t = 1195 s` | `3476 kB / 5 fd` | `3336 kB / 9 fd` | `1676 kB / 6 fd` | `1676 kB / 6 fd` |
| `t = 1797 s` | `3476 kB / 5 fd` | `3336 kB / 9 fd` | `1676 kB / 6 fd` | `1672 kB / 6 fd` |
| `t = 2397 s` | `3476 kB / 5 fd` | `3336 kB / 9 fd` | `1664 kB / 6 fd` | `1676 kB / 6 fd` |
| `t = 2997 s` | `3476 kB / 5 fd` | `3336 kB / 9 fd` | `1664 kB / 6 fd` | `1672 kB / 6 fd` |
| `t = 3578 s` | `3476 kB / 5 fd` | `3336 kB / 9 fd` | `1672 kB / 6 fd` | `1672 kB / 6 fd` |

- **IPC 资源退出清理**：压测结束优雅关闭后，`IPC Cleanup Audit : PASS (zero leaked SHM or UDS files)`。

---

## 五、总结与可写入简历的实测支撑数据

至此，第二周 **Day 8～Day 9 工业级容错自愈与零泄漏审计阶段** 全部达标闭环，以下实测数据可直接用于后续第二版简历更新：
- **60 分钟随机 `kill -9` 混沌注入（14 次强杀）**：全数自愈无超时，恢复延迟 **`73.1 ~ 94.6 ms`**（均值 **`83.1 ms`**），上游连续发布 **`109,149` 帧零丢帧（`dropped=0`）**，稳态 `VmRSS` 增量 **`0.00 MB`**、全角色句柄数全程恒定。
- **Valgrind Memcheck + FD 全链路审计**：父子 4 进程均实现 **`definitely lost: 0 bytes`**、**`0 errors`**、**`0` 句柄泄漏**。

> **板端 Git 提交提示**：提交 Day 9 成果时，记得将板端 `include/zeroflow/common/clock.hpp`、`include/zeroflow/common/crc32.hpp`、`include/zeroflow/common/unique_fd.hpp`、`configs/chaos_1w2r_dag.yaml`、`tests/fault_injection/run_chaos_60min.sh`、`docs/03_fault_recovery_verification.md` 及相关日志一并纳入版本控制。
