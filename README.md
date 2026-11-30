# ZeroFlow-Edge

面向嵌入式 Linux（RK3588 / ARM64）的高性能多进程零拷贝（Zero-Copy）流水线运行时框架，专为多路视觉采集、AI 推理与流媒体录制等高带宽低延迟场景设计。

---

## 1. 核心特性与架构设计

- **数据面与控制面分离（Data / Control Plane Separation）**
  - **数据面（Data Plane）**：基于 POSIX 共享内存（`shm_open` + `mmap`，`PosixShmArena`）构建预分配环形槽位池（默认 `16 slots × 8 MiB`）。前 `4 KiB` 为页对齐元数据区（`ArenaHeader` 与严格 `64B` Cache-Line 对齐的 `SlotMeta`，消除多核伪共享），其后紧接大帧负载槽位。
  - **控制面（Control Plane）**：基于 Unix Domain Socket `SOCK_SEQPACKET`（`UdsPublisherPort` / `UdsSubscriberPort`）配合 `epoll` 事件循环，仅在进程间传递定长 **32 字节** `SlotDescriptor`（含 `slot_index`、`generation`、`frame_seq`、`timestamp_us`、`payload_bytes`、`width`、`height_and_fmt`），天然保留消息边界，避免 TCP 流式拆包/粘包开销。
- **ARM64 弱内存序无锁引用计数（Lock-Free Refcounting under Weak Memory Ordering）**
  - 槽位生命周期状态机 `SlotState`（`kFree -> kWriting -> kReady -> kReclaiming -> kFree`）全程采用 `std::atomic` 原子状态机与显式内存序（Acquire-Release 语义）：
    - 发布者通过 `compare_exchange_strong(acq_rel, acquire)` 抢占空闲槽位，写完帧负载后通过 `state.store(kReady, release)` 发布；
    - 订阅者以 `acquire` 加载状态、校验 `generation`（防 ABA 过期描述符误读）与 `subscriber_mask` 对应比特位；
    - 消费端由 RAII 守卫 `ReadOnlySlot` 托管生命周期，析构或 `reset()` 时依次原子清除 `subscriber_mask`（`fetch_and(~bit, acq_rel)`）并执行 `ref_count.fetch_sub(1, acq_rel)`，最后一个释放者（`prev_ref == 1`）递增 `generation` 并将槽位安全归还 `kFree`。
- **硬件级 `PROT_READ` 只读隔离（MMU Hardware Read-Only Isolation）**
  - `PosixShmArena` 支持 `kCreator`、`kProducer`、`kConsumer` 三种映射角色。订阅者进程（`kConsumer`）采用分段 `mmap`：仅对 `4 KiB` Header 元数据区映射 `PROT_READ | PROT_WRITE`（用于原子归还引用计数），而对 Data Slots 负载区强制映射为 `PROT_READ`。若消费端算子代码意外越界写入帧数据，将由硬件 MMU 直接触发 `SIGSEGV` 拦截，从根源杜绝多消费者互相踩踏内存。
- **声明式 YAML 拓扑与 Kahn + DFS 环检测（DAG Validation & Bitmask Precomputation）**
  - 通过 `pipeline_config` 解析 YAML 流水线拓扑，`dag_validator` 执行节点/端口唯一性检查、端口引用完整性校验，并以 **Kahn 算法** 生成确定性拓扑启动序；若存在有向环则通过 **DFS 三色标记法** 精确还原具体成环路径（`cycle_path`）。
  - 编译/校验期为每个输出端口预计算 `PortFanoutInfo`（扇出度上限 `<= 32`、32 位 `initial_subscriber_mask` 及下游 `subscriber_id` 分配），运行时直接按位追踪各消费者持帧状态。
- **`Coordinator` 进程守护与 `kill -9` 孤儿槽位精准回收（Process Supervision & Orphan Reclamation）**
  - `Coordinator` 按拓扑顺序拉起所有算子子进程并等待上游 `.sock` 就绪；主循环使用 `signalfd` + `timerfd` + `epoll` 统一接管 `SIGINT` / `SIGTERM` / `SIGCHLD` 与定时停机。
  - 当任意子进程异常崩溃或被 `kill -9` 强杀触发 `SIGCHLD` 时，`reclaim_orphan_slots()` 扫描所有 `SlotMeta`：若死者为 `kWriting` 槽位的 `writer_pid` 则递增 `generation` 并立即重置为 `kFree`；若死者为 `kReady` 槽位 `subscriber_mask` 中的在途消费者，则原子清除其比特位并递减 `ref_count`，当计数归零时安全回收槽位，确保共享内存池零泄漏（`leaked_slots=0 / 16`），并依据 `restart_policy`（`always` / `on-failure` / `never`）拉起故障节点。

---

## 2. 系统架构与数据流图

```text
+-----------------------------------------------------------------------------+
|                        Coordinator (zf_coordinator)                         |
|  1. YAML Parse & Kahn+DFS DAG Validate  -> Precompute Topo Order & Bitmask  |
|  2. Create PosixShmArena (/dev/shm/<pool>, Header RW + Data Slots)          |
|  3. Spawn Operators in Topo Order, wait .sock ready                         |
|  4. epoll + signalfd + timerfd: handle SIGCHLD -> reclaim_orphan_slots()    |
+-------+-----------------------------+-----------------------------+---------+
        | spawn & supervise           | spawn & supervise           | spawn & supervise
        v                             v                             v
+---------------+             +---------------+             +---------------+
|  Writer Node  |             | Reader Node 0 |             | Reader Node N |
| (kProducer)   |             | (kConsumer)   |             | (kConsumer)   |
+-------+-------+             +-------+-------+             +-------+-------+
        |                             ^                             ^
        | 1. CAS acquire kFree        | 4. epoll_wait(UDS)          |
        | 2. Write payload (RW)       |    recv 32B SlotDescriptor  |
        | 3. store(kReady, release)   | 5. Read payload (PROT_READ) |
        |    + UDS SOCK_SEQPACKET     | 6. ~ReadOnlySlot():         |
        |      broadcast 32B desc ----+----+  fetch_and(~bit)       |
        |                             |    |  fetch_sub(ref_count)  |
        v                             v    v                        v
+-----------------------------------------------------------------------------+
|                POSIX Shared Memory (/dev/shm/<pool_name>)                   |
|  [0..4095B]   Header Region (MAP_SHARED, RW for Producer & Consumer)        |
|               |- ArenaHeader (64B aligned)                                  |
|               '- SlotMeta[0..N-1] (64B cache-line aligned: state,           |
|                  ref_count, subscriber_mask, generation, writer_pid, ...)   |
|  [4096B..End] Data Slots (16 x 8 MiB)                                       |
|               |- Producer mmap: PROT_READ | PROT_WRITE                      |
|               '- Consumer mmap: PROT_READ  (MMU-enforced read-only)         |
+-----------------------------------------------------------------------------+
```

---

## 3. 仓库目录结构

```text
ZeroFlow-Edge/
├── CMakeLists.txt                  # C++17 构建配置（支持 ASan/UBSan 开关与 Release 优化）
├── configs/
│   ├── bench_1080p_shm.yaml        # 1080p30 SHM+UDS 压测拓扑配置
│   ├── bench_1080p_tcp.yaml        # 1080p30 TCP Loopback 对照组配置
│   ├── dummy_diamond_dag.yaml      # 菱形拓扑多进程联调演示配置
│   └── edge_security_dag.yaml      # 边缘安防流水线拓扑模板
├── include/zeroflow/
│   ├── common/                     # monotonic_raw 时钟与 CRC32 工具
│   ├── core/                       # PipelineConfig / DagValidator / OperatorNode / Coordinator / NodeCli
│   └── ipc/                        # SlotDescriptor(32B) / PosixShmArena / UdsChannel / TcpTransport
├── src/
│   ├── core/                       # 配置解析、DAG 校验、算子基类、Coordinator 与 CLI 入口
│   ├── ipc/                        # 共享内存池、UDS SEQPACKET 端口、TCP 对照传输实现
│   └── nodes/                      # zf_dummy_source / zf_dummy_transform / zf_dummy_sink
├── tests/
│   ├── unit/                       # 6 套 GoogleTest + ASan/UBSan 单元测试与端到端故障注入测试
│   └── benchmark/                  # bench_shm_vs_tcp 与 bench_shm_pool_stress
├── scripts/
│   ├── setup_env.sh                # 嵌入式开发环境依赖与硬件节点检查脚本
│   └── run_week1_benchmark.sh      # 绑大核、自动切换/恢复 governor 的一键稳态压测脚本
└── docs/
    ├── week1_bench_rk3588.log      # RK3588 实机完整压测原始日志
    └── week1_big_little_rk3588.log # RK3588 大小核绑核与 DVFS 对照日志
```

---

## 4. RK3588 实机稳态压测对比

### 4.1 测试环境与变量控制

所有数据均采集自实机无修改日志 [`docs/week1_bench_rk3588.log`](docs/week1_bench_rk3588.log)：

- **硬件平台**：野火 LubanCat-5（Rockchip RK3588，4×Cortex-A76 @ 2.304 GHz + 4×Cortex-A55 @ 1.800 GHz）
- **操作系统 / 内核**：Ubuntu 22.04.5 LTS，`Linux 6.1.75 #1 SMP aarch64`
- **编译配置**：`-DCMAKE_BUILD_TYPE=Release -DZEROFLOW_ENABLE_ASAN=OFF`（`-O3 -DNDEBUG`，通过 `ldd` 确认未链接 ASan/UBSan）
- **CPU 调度控制**：`taskset -c 4-7` 绑定 4 颗 Cortex-A76 大核；脚本通过 `trap` 在压测前将 `policy4` 与 `policy6` 切换为 `performance`，退出后自动恢复为 `schedutil`
- **测试负载**：`1920×1080 BGR24`（单帧 `6,220,800 Bytes` / `6.22 MB`），`30 Hz` 恒定帧率推送，16 槽位共享内存池；所有 Reader 均读取并累加帧首尾校验和（`chk=`）防止编译器优化消除
- **公平对照组（TCP Loopback）**：`127.0.0.1` 回环传输，`TCP_NODELAY` 开启（禁用 Nagle 算法），接收端预分配复用缓冲区（避免逐帧 `malloc`），循环处理 Partial Read/Write
- **系统开销统计**：当前 Rockchip `6.1.75` 系统镜像未预装内核匹配版本的 `perf` 二进制，`run_week1_benchmark.sh` 自动降级使用 `/usr/bin/time -v`（GNU time 1.9）与进程内 `getrusage(RUSAGE_SELF)` 采集 CPU 耗时与上下文切换数据

### 4.2 主测试对比：1080p30 1 写 2 读（300 帧稳态，Warmup 20 帧）

| 对比指标 | SHM + UDS Zero-Copy | TCP Loopback Control | 降幅 / 提升幅度 |
| :--- | :---: | :---: | :---: |
| **Reader 0 延迟（P50 / P95 / P99）** | `16.9 / 27.4 / 33.2 us` | `4407.5 / 4490.6 / 4532.6 us` | P50 **-99.62%** / P99 **-99.27%** |
| **Reader 1 延迟（P50 / P95 / P99）** | `19.0 / 28.6 / 40.5 us` | `8742.1 / 8855.8 / 8947.4 us` | P50 **-99.78%**（460.1×） / P99 **-99.55%**（220.9×） |
| **双 Reader 平均 P50 / P99 延迟** | `17.95 / 36.85 us` | `6574.8 / 6740.0 us` | P50 **-99.73%** / P99 **-99.45%** |
| **Writer 进程 CPU 耗时** | `597.4 ms` | `3323.7 ms` | **-82.03%** |
| **Reader 进程总 CPU 耗时（R0 + R1）** | `5.3 ms`（2.7 + 2.6） | `1113.0 ms`（557.7 + 555.3） | **-99.52%** |
| **总 CPU 耗时（Writer + Readers）** | `602.7 ms` | `4436.7 ms` | **-86.42%**（降至约 1/7.36） |
| **主动上下文切换（Voluntary Ctx）** | `968` 次 | `30,993` 次 | **-96.88%** |
| **整组 CPU 占用（GNU time）** | `5%`（User 0.57s / Sys 0.05s） | `41%`（User 0.02s / Sys 4.41s） | 系统态耗时 **4.41s -> 0.05s** |
| **数据完整性与槽位审计** | `dropped=0`, `chk=0x15040`, `leaked_slots=0 / 16` | `chk=0x15040` | 字节校验完全一致、零泄漏 |

### 4.3 扇出扩展性对比：1W1R / 1W2R / 1W4R（各 120 帧，1080p30，Warmup 10 帧）

| 扇出拓扑 | 传输模式 | Writer CPU | Readers CPU 合计 | 总 CPU 耗时（降幅） | 最慢 Reader P50（降幅） | 最慢 Reader P99（降幅） |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **1W1R** | SHM + UDS | `289.9 ms` | `1.4 ms` | `291.3 ms`（**-71.42%**） | `18.1 us`（**-99.59%**） | `65.9 us`（**-98.53%**） |
| **1W1R** | TCP Loopback | `794.7 ms` | `224.6 ms` | `1019.3 ms` | `4392.6 us` | `4488.6 us` |
| **1W2R** | SHM + UDS | `286.4 ms` | `3.2 ms` | `289.6 ms`（**-84.15%**） | `19.2 us`（**-99.78%**） | `61.2 us`（**-99.32%**） |
| **1W2R** | TCP Loopback | `1365.6 ms` | `462.1 ms` | `1827.7 ms` | `8807.1 us` | `9030.2 us` |
| **1W4R** | SHM + UDS | `292.3 ms` | `7.5 ms` | `299.8 ms`（**-85.68%**） | `34.1 us`（**-99.67%**） | `121.6 us`（**-98.83%**） |
| **1W4R** | TCP Loopback | `1452.6 ms` | `641.4 ms` | `2094.0 ms` | `10289.0 us` | `10387.9 us` |

> **关键发现**：在 1 写 4 读（`1W4R`，单帧 `6.22 MB` × 4 路 = 约 `746 MB/s` 等效扇出带宽）下，TCP 回环因发送端需串行向 4 个套接字执行 `send()` 内核拷贝，末尾 `Reader 3` 的 P50 延迟恶化至 `10.29 ms`（线性排队效应）；而 SHM + UDS 组只需写入共享内存 1 次并广播 4 个 32B 描述符，Writer CPU 几乎恒定（`286.4 ~ 292.3 ms`），最慢 Reader P50 仅 `34.1 us`，所有规模均满足 `leaked_slots=0 / 16` 且 `chk=0x4286` 完全一致。

### 4.4 大小核绑核与 DVFS 调频影响对比（1W2R，300 帧，1080p30）

为量化 RK3588 异构大小核（4×A76 + 4×A55）调度与调频策略对尾延迟的影响，补充采集了 4 组对照（详见 [`docs/week1_big_little_rk3588.log`](docs/week1_big_little_rk3588.log)，均 `dropped=0`、`chk=0x15040`、`leaked_slots=0 / 16`）：

**SHM + UDS Zero-Copy 对照：**

| 测试配置 | CPU 绑定 | Governor（p0 / p4 / p6） | R0 / R1 P50（us） | R0 / R1 P99（us） | 最差 Max（us） | Writer + Readers CPU（ms） | 整组 CPU% |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **不绑核（默认调度）** | `0-7` | `perf / schedutil / schedutil` | `184.0 / 278.2` | `248.5 / 368.7` | `541.9` | `785.7 + 50.1 = 835.8` | `8%` |
| **绑 A76 大核 + 动态调频** | `4-7` | `- / schedutil / schedutil` | `279.4 / 294.0` | `308.0 / 321.4` | `399.6` | `765.2 + 61.0 = 826.2` | `8%` |
| **绑 A55 小核 + 满频** | `0-3` | `performance / - / -` | `198.3 / 210.0` | `232.7 / 246.7` | `279.1` | `849.4 + 37.3 = 886.7` | `8%` |
| **绑 A76 大核 + 锁频（基准）** | `4-7` | `- / performance / performance` | **`17.2 / 19.5`** | **`45.5 / 52.8`** | **`61.0`** | **`597.6 + 6.8 = 604.4`** | **`5%`** |

**TCP Loopback 对照：**

| 测试配置 | CPU 绑定 | Governor | R0 / R1 P50（us） | R0 / R1 P99（us） | 最差 Max（us） | Writer + Readers CPU（ms） | 整组 CPU% |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **不绑核（默认调度）** | `0-7` | `p0=perf, p4/6=schedutil` | `5613.0 / 11028.6` | `7535.3 / 12944.2` | `15047.3` | `3976.4 + 1847.3 = 5823.7` | `54%` |
| **绑 A55 小核** | `0-3` | `p0=performance` | `6634.7 / 13125.8` | `7200.5 / 13824.1` | `14205.5` | `4821.5 + 2619.7 = 7441.2` | `69%` |
| **绑 A76 大核 + 锁频** | `4-7` | `p4/6=performance` | **`4370.5 / 8693.5`** | **`4481.3 / 8909.3`** | **`8935.0`** | **`3313.0 + 1161.3 = 4474.3`** | **`41%`** |

> **调优依据**：仅绑大核而保留 `schedutil` 时，30 FPS 帧间 33 ms 休眠导致 A76 降入低频，而零拷贝接收耗时过短来不及触发升频窗口，P50 反而停留在 `279.4~294.0 us`；不绑核时最大尾延迟出现跨集群毛刺（SHM Max 达 `541.9 us`、TCP Max 达 `15.05 ms`）。唯有 **「`taskset -c 4-7` 绑大核 + `performance` 锁频」** 可将 SHM P50 压低至 `17.2~19.5 us`（较未绑核/动态调频再降 10~15 倍）。

---

## 5. 构建、测试与复现指南

### 5.1 安装系统依赖（首次配置）

```bash
./scripts/setup_env.sh
```

### 5.2 Debug 编译与 ASan/UBSan 全量单元测试（`ctest`）

```bash
cmake -B build -G Ninja -DCMAKE_BUILD_TYPE=Debug -DZEROFLOW_ENABLE_ASAN=ON
cmake --build build -j
ctest --test-dir build --output-on-failure
```

当前包含 6 套测试套件（ASan + UBSan 全量通过）：
1. `Day1ContractsTest`：32B `SlotDescriptor` / 64B `SlotMeta` ABI 契约校验
2. `DagParserTest`：YAML 解析、Kahn 拓扑排序与 DFS 成环路径检测
3. `ShmAllocatorTest`：无锁槽位分配、引用计数、ABA `generation` 防护与 `PROT_READ` 只读隔离验证
4. `UdsNodeTest`：`OperatorNode` + UDS `SOCK_SEQPACKET` 多进程消息收发验证
5. `CoordinatorE2ETest`：全链路启动、`kill -9` 强杀孤儿槽位回收与节点自重启测试
6. `TcpTransportTest`：`TcpPublisher` / `TcpSubscriber` 扇出与收发一致性测试

### 5.3 DAG 校验与多进程联调示例

```bash
# 1. 验证菱形拓扑配置、启动顺序与扇出掩码
./build/zf_dag_check configs/dummy_diamond_dag.yaml

# 2. 启动 Coordinator 守护运行菱形流水线 5 秒后自动优雅停机
./build/zf_coordinator configs/dummy_diamond_dag.yaml --duration-sec 5
```

### 5.4 Release 编译与 RK3588 一键稳态压测复现

```bash
cmake -B build-release -G Ninja -DCMAKE_BUILD_TYPE=Release -DZEROFLOW_ENABLE_ASAN=OFF
cmake --build build-release --target bench_shm_vs_tcp -j
./scripts/run_week1_benchmark.sh
```

脚本会自动绑定 `CPU 4-7`（Cortex-A76 大核）、将 `policy4`/`policy6` 临时切至 `performance`（退出时通过 `trap` 自动恢复原策略），并将完整输出保存至 [`docs/week1_bench_rk3588.log`](docs/week1_bench_rk3588.log)。
