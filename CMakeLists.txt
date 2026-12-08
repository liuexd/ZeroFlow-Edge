cmake_minimum_required(VERSION 3.20)
project(ZeroFlowEdge VERSION 0.1.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

option(ZEROFLOW_BUILD_TESTS "Build unit tests and benchmark targets" ON)
option(ZEROFLOW_ENABLE_ASAN "Enable AddressSanitizer and UBSan" ON)

add_compile_options(
    -Wall
    -Wextra
    -Wpedantic
    -Werror=return-type
)

if(ZEROFLOW_ENABLE_ASAN AND NOT CMAKE_BUILD_TYPE STREQUAL "Release")
    message(STATUS "ZeroFlow-Edge: ASan + UBSan ENABLED")
    add_compile_options(-fsanitize=address,undefined -fno-omit-frame-pointer)
    add_link_options(-fsanitize=address,undefined)
else()
    message(STATUS "ZeroFlow-Edge: Sanitizers DISABLED (Release / Benchmark mode)")
endif()

find_package(Threads REQUIRED)
find_package(yaml-cpp REQUIRED)

add_library(zeroflow_headers INTERFACE)
target_include_directories(zeroflow_headers INTERFACE
    ${CMAKE_CURRENT_SOURCE_DIR}/include
)
target_link_libraries(zeroflow_headers INTERFACE
    Threads::Threads
    rt
)

# Day 3, 4, 6 通信底座：POSIX 共享内存池 + UDS 信令通道 + TCP 对照组
add_library(zeroflow_ipc STATIC
    src/ipc/shm_arena.cpp
    src/ipc/uds_channel.cpp
    src/ipc/tcp_transport.cpp
)
target_link_libraries(zeroflow_ipc PUBLIC
    zeroflow_headers
)

# Day 2, 4, 5 核心库：配置解析、DAG 校验、OperatorNode 与 Coordinator 守护框架
add_library(zeroflow_core STATIC
    src/core/pipeline_config.cpp
    src/core/dag_validator.cpp
    src/core/operator_node.cpp
    src/core/node_cli.cpp
    src/core/coordinator.cpp
)
target_link_libraries(zeroflow_core PUBLIC
    zeroflow_headers
    zeroflow_ipc
    yaml-cpp
)

add_executable(zf_dag_check
    src/core/zf_dag_check_main.cpp
)
target_link_libraries(zf_dag_check PRIVATE
    zeroflow_core
)

add_executable(zf_coordinator
    src/core/zf_coordinator_main.cpp
)
target_link_libraries(zf_coordinator PRIVATE
    zeroflow_core
)

add_executable(zf_dummy_source
    src/nodes/zf_dummy_source_main.cpp
)
target_link_libraries(zf_dummy_source PRIVATE
    zeroflow_core
)

add_executable(zf_dummy_transform
    src/nodes/zf_dummy_transform_main.cpp
)
target_link_libraries(zf_dummy_transform PRIVATE
    zeroflow_core
)

add_executable(zf_dummy_sink
    src/nodes/zf_dummy_sink_main.cpp
)
target_link_libraries(zf_dummy_sink PRIVATE
    zeroflow_core
)

add_executable(zf_ppm_sink
    src/nodes/zf_ppm_sink_main.cpp
)
target_link_libraries(zf_ppm_sink PRIVATE
    zeroflow_core
)

if(ZEROFLOW_BUILD_TESTS)
    enable_testing()
    find_package(GTest REQUIRED)

    add_executable(test_day1_contracts
        tests/unit/test_day1_contracts.cpp
    )
    target_link_libraries(test_day1_contracts PRIVATE
        zeroflow_headers
        GTest::gtest_main
    )
    add_test(NAME Day1ContractsTest COMMAND test_day1_contracts)

    add_executable(test_dag_parser
        tests/unit/test_dag_parser.cpp
    )
    target_link_libraries(test_dag_parser PRIVATE
        zeroflow_core
        GTest::gtest_main
    )
    add_test(NAME DagParserTest COMMAND test_dag_parser)

    add_executable(test_shm_allocator
        tests/unit/test_shm_allocator.cpp
    )
    target_link_libraries(test_shm_allocator PRIVATE
        zeroflow_ipc
        GTest::gtest_main
    )
    add_test(NAME ShmAllocatorTest COMMAND test_shm_allocator)

    add_executable(test_uds_node
        tests/unit/test_uds_node.cpp
    )
    target_link_libraries(test_uds_node PRIVATE
        zeroflow_core
        GTest::gtest_main
    )
    add_test(NAME UdsNodeTest COMMAND test_uds_node)

    add_executable(test_coordinator_e2e
        tests/unit/test_coordinator_e2e.cpp
    )
    target_compile_definitions(test_coordinator_e2e PRIVATE
        ZEROFLOW_BIN_DIR="${CMAKE_BINARY_DIR}"
    )
    target_link_libraries(test_coordinator_e2e PRIVATE
        zeroflow_core
        GTest::gtest_main
    )
    add_test(NAME CoordinatorE2ETest COMMAND test_coordinator_e2e)

    add_executable(test_tcp_transport
        tests/unit/test_tcp_transport.cpp
    )
    target_link_libraries(test_tcp_transport PRIVATE
        zeroflow_core
        GTest::gtest_main
    )
    add_test(NAME TcpTransportTest COMMAND test_tcp_transport)

    add_executable(bench_shm_pool_stress
        tests/benchmark/bench_shm_pool_stress.cpp
    )
    target_link_libraries(bench_shm_pool_stress PRIVATE
        zeroflow_ipc
    )

    add_executable(bench_shm_vs_tcp
        tests/benchmark/bench_shm_vs_tcp.cpp
    )
    target_link_libraries(bench_shm_vs_tcp PRIVATE
        zeroflow_core
    )

    add_executable(test_day8_fault_isolation
        tests/unit/test_day8_fault_isolation.cpp
    )
    target_compile_definitions(test_day8_fault_isolation PRIVATE
        ZEROFLOW_BIN_DIR="${CMAKE_BINARY_DIR}"
    )
    target_link_libraries(test_day8_fault_isolation PRIVATE
        zeroflow_core
        GTest::gtest_main
    )
    add_dependencies(test_day8_fault_isolation zf_dummy_source zf_dummy_sink)
    add_test(NAME Day8FaultIsolationTest COMMAND test_day8_fault_isolation)
    set_tests_properties(Day8FaultIsolationTest PROPERTIES TIMEOUT 25)

    add_executable(slow_consumer_test
        tests/benchmark/slow_consumer_test.cpp
    )
    target_link_libraries(slow_consumer_test PRIVATE
        zeroflow_core
    )
endif()

# Day 10-13 流媒体算子（自动检测 FFmpeg 开发库，缺失时跳过以不阻塞底座构建）
find_package(PkgConfig QUIET)
if(PkgConfig_FOUND)
    pkg_check_modules(FFMPEG QUIET IMPORTED_TARGET
        libavformat
        libavcodec
        libavutil
        libswscale
    )
endif()

if(FFMPEG_FOUND)
    message(STATUS "ZeroFlow-Edge: FFmpeg FOUND -> building media nodes")
    add_executable(zf_capture_node
        nodes/capture_node/ffmpeg_file_backend.cpp
        nodes/capture_node/zf_capture_main.cpp
    )
    target_link_libraries(zf_capture_node PRIVATE
        zeroflow_core
        PkgConfig::FFMPEG
    )

# Day 12-13: H.264 零延迟编码、5 秒 IDR 环形预录、无损 MP4 与 RTSP 断网隔离库
    add_library(zeroflow_stream_record_lib STATIC
        nodes/stream_record_node/encoded_ring_buffer.cpp
        nodes/stream_record_node/h264_encoder.cpp
        nodes/stream_record_node/mp4_event_muxer.cpp
        nodes/stream_record_node/rtsp_pusher.cpp
    )
    target_include_directories(zeroflow_stream_record_lib PUBLIC
        ${CMAKE_CURRENT_SOURCE_DIR}/nodes/stream_record_node
    )
    target_link_libraries(zeroflow_stream_record_lib PUBLIC
        PkgConfig::FFMPEG
        pthread
    )

    add_executable(zf_stream_record_node
        nodes/stream_record_node/zf_stream_record_main.cpp
    )
    target_link_libraries(zf_stream_record_node PRIVATE
        zeroflow_core
        zeroflow_stream_record_lib
    )

    if(ZEROFLOW_BUILD_TESTS)
        add_executable(test_ring_buffer
            tests/unit/test_ring_buffer.cpp
        )
        target_link_libraries(test_ring_buffer PRIVATE
            zeroflow_stream_record_lib
            GTest::gtest_main
        )
        add_test(NAME RingBufferTest COMMAND test_ring_buffer)
    endif()
else()
    message(STATUS "ZeroFlow-Edge: FFmpeg dev libs NOT found -> skipping media nodes")
endif()
