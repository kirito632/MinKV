cmake_minimum_required(VERSION 3.10)
project(MinKV VERSION 0.1.0)

# ==========================================
# 【重要】默认 Release 构建
# 性能基准测试数据（18M QPS）用 `cmake -DCMAKE_BUILD_TYPE=Release
#       -DCMAKE_CXX_FLAGS="-O2 -march=native -mavx2 -mfma"` 测得
# 如需 Debug，显式指定: cmake -DCMAKE_BUILD_TYPE=Debug ..
# ==========================================
if(NOT CMAKE_BUILD_TYPE)
    set(CMAKE_BUILD_TYPE "Release")
    message(STATUS "Defaulting to Release build. Use -DCMAKE_BUILD_TYPE=Debug for debug.")
endif()

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

# ==========================================
# 【关键】启用 CPU 本地优化 + SIMD 指令集
# -march=native:     启用当前 CPU 所有优化（指令集、调度、cache 大小等）
# -mavx2 -mfma:     显式启用 AVX2+FMA（冗余安全，与 -march=native 重叠但无冲突）
# 注意: 基准测试的 18M QPS 数据是用 `-O2 -march=native -mavx2 -mfma` 测得的
# ==========================================
if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
    add_compile_options(-march=native -mavx2 -mfma)
elseif(MSVC)
    add_compile_options(/arch:AVX2)
endif()

# ==========================================
# 编译期诊断开关（必须在 minkv_core 之前定义，保证库与消费者宏一致）
# ==========================================
option(GCM_LATENCY_TRACE "Enable GCM latency trace (validation logs)" OFF)
if(GCM_LATENCY_TRACE)
    message(STATUS "GCM_LATENCY_TRACE enabled - validation logs active")
endif()

option(HNSW_TRACE_DISTANCE "Count HNSW distance evaluations (benchmark only)" OFF)
if(HNSW_TRACE_DISTANCE)
    message(STATUS "HNSW_TRACE_DISTANCE enabled - distance counts available")
endif()

# 显式模板实例化开关：开启时在 minkv_core 中单次实例化 ShardedCache<string,string>
# 并向链接 minkv_core 的消费者透传 MINKV_EXTERN_SHARDED_CACHE（独立头文件消费者不受影响）。
option(MINKV_EXPLICIT_SHARDED_CACHE_INSTANTIATION
    "Explicitly instantiate ShardedCache<string,string> in minkv_core with extern template"
    ON)

# ==========================================
# 查找依赖包
# ==========================================
# rapidcheck: 先尝试 find_path 找头文件（兼容手动安装/非标准路径）
# 如果找不到，再尝试 find_package 通过 CMake config 定位
find_path(RAPIDCHECK_INCLUDE_DIR rapidcheck.h
    HINTS /usr/include /usr/local/include /opt/homebrew/include
    DOC "Path to rapidcheck.h"
)
if(RAPIDCHECK_INCLUDE_DIR)
    message(STATUS "Found rapidcheck: ${RAPIDCHECK_INCLUDE_DIR}")
    add_library(rapidcheck STATIC IMPORTED GLOBAL)
    find_library(RAPIDCHECK_LIBRARY rapidcheck
        HINTS /usr/lib/x86_64-linux-gnu /usr/local/lib /usr/lib /usr/lib64
    )
    if(RAPIDCHECK_LIBRARY)
        set_target_properties(rapidcheck PROPERTIES
            IMPORTED_LOCATION "${RAPIDCHECK_LIBRARY}"
            INTERFACE_INCLUDE_DIRECTORIES "${RAPIDCHECK_INCLUDE_DIR}"
        )
    else()
        # 只有头文件，没有库文件 — 作为 INTERFACE 库
        set_target_properties(rapidcheck PROPERTIES
            INTERFACE_INCLUDE_DIRECTORIES "${RAPIDCHECK_INCLUDE_DIR}"
        )
    endif()
    unset(RAPIDCHECK_INCLUDE_DIR)
    unset(RAPIDCHECK_LIBRARY)
else()
    find_package(rapidcheck QUIET)
    if(NOT rapidcheck_FOUND)
        message(FATAL_ERROR
            "rapidcheck not found. Install it via:\n"
            "  sudo apt install librapidcheck-dev   # Debian/Ubuntu\n"
            "  brew install rapidcheck              # macOS\n"
            "Or set -DCMAKE_PREFIX_PATH=/path/to/rapidcheck"
        )
    endif()
endif()

# 设置输出目录
set(CMAKE_ARCHIVE_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/lib)
set(CMAKE_LIBRARY_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/lib)
set(CMAKE_RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/bin)

# ==========================================
# 核心静态库 minkv_core（公共实现只编译一次）
# 明确列举源文件，避免 GLOB_RECURSE 隐式夹带或重复拼接；
# 不引入 rapidcheck 或 nlohmann_json 依赖。
# ==========================================
set(MINKV_CORE_SOURCES
    src/base/append_file.cpp
    src/base/async_logger.cpp
    src/base/expiration_manager.cpp
    src/persistence/group_commit.cpp
    src/persistence/wal.cpp
    src/vector/hnsw_index.cpp
    src/vector/vector_ann_index.cpp
    src/graph/graph_serializer.cpp
    src/graph/graph_store.cpp
)

if(MINKV_EXPLICIT_SHARDED_CACHE_INSTANTIATION)
    list(APPEND MINKV_CORE_SOURCES src/core/sharded_cache_vector_impl.cpp)
endif()

add_library(minkv_core STATIC ${MINKV_CORE_SOURCES})
target_include_directories(minkv_core PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/src)
target_link_libraries(minkv_core PUBLIC pthread)

if(GCM_LATENCY_TRACE)
    target_compile_definitions(minkv_core PUBLIC GCM_LATENCY_TRACE)
endif()
if(HNSW_TRACE_DISTANCE)
    target_compile_definitions(minkv_core PUBLIC HNSW_TRACE_DISTANCE)
endif()
if(MINKV_EXPLICIT_SHARDED_CACHE_INSTANTIATION)
    target_compile_definitions(minkv_core PUBLIC MINKV_EXTERN_SHARDED_CACHE)
endif()

# ==========================================
# 向量化功能测试 (Vector Search Tests)
# ==========================================
add_executable(benchmark_vector tests/benchmark_vector.cpp)
target_link_libraries(benchmark_vector PRIVATE minkv_core)

add_executable(test_vector_integration tests/test_vector_integration.cpp)
target_link_libraries(test_vector_integration PRIVATE minkv_core)

# ==========================================
# 综合压力测试 (Comprehensive Benchmark)
# 18M QPS 数据用 -O2 -march=native -mavx2 -mfma 测得
# 优化级由 CMAKE_BUILD_TYPE 统一控制
# ==========================================
add_executable(comprehensive_benchmark src/tests/comprehensive_benchmark.cpp)
target_link_libraries(comprehensive_benchmark PRIVATE minkv_core)

# ==========================================
# 定向性能诊断测试 (Focused Perf Test)
# ==========================================
add_executable(focused_perf_test src/tests/focused_perf_test.cpp)
target_link_libraries(focused_perf_test PRIVATE minkv_core)

# ==========================================
# 微基准测试 (Micro Benchmark)
# ==========================================
add_executable(micro_benchmark src/tests/micro_benchmark.cpp)
target_link_libraries(micro_benchmark PRIVATE pthread)

# ==========================================
# WAL性能对比测试 (WAL Performance Benchmark)
# ==========================================
add_executable(wal_performance_benchmark tests/wal_performance_benchmark.cpp)
target_link_libraries(wal_performance_benchmark PRIVATE minkv_core)

# ==========================================
# 异步日志系统测试 (Async Logger Test)
# ==========================================
add_executable(async_logger_test tests/async_logger_test.cpp)
target_link_libraries(async_logger_test PRIVATE minkv_core)

# ==========================================
# 过期管理异常处理测试 (Expiration Exception Test)
# ==========================================
add_executable(expiration_exception_test tests/expiration_exception_test.cpp)
target_link_libraries(expiration_exception_test PRIVATE minkv_core)

# ==========================================
# Group Commit系统测试 (Group Commit Test)
# ==========================================
add_executable(group_commit_test tests/group_commit_test.cpp)
target_link_libraries(group_commit_test PRIVATE minkv_core)

add_executable(test_sharded_cache_constructor
    tests/unit/test_sharded_cache_constructor.cpp
)
target_link_libraries(test_sharded_cache_constructor PRIVATE minkv_core)

if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/tests/unit/test_lru.cpp")
    add_executable(test_lru tests/unit/test_lru.cpp)
    target_link_libraries(test_lru PRIVATE minkv_core)
endif()

if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/tests/unit/test_sharded_expiration.cpp")
    add_executable(test_sharded_expiration tests/unit/test_sharded_expiration.cpp)
    target_link_libraries(test_sharded_expiration PRIVATE minkv_core)
endif()

if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/tests/unit/test_stats.cpp")
    add_executable(test_stats tests/unit/test_stats.cpp)
    target_link_libraries(test_stats PRIVATE minkv_core)
endif()

# ==========================================
# Graph-on-KV 测试 (Graph Layer Tests)
# ==========================================
# Serializer property-based tests (Phase 1, rapidcheck)
if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/tests/graph/test_graph_serializer.cpp")
    add_executable(test_graph_serializer tests/graph/test_graph_serializer.cpp)
    target_link_libraries(test_graph_serializer PRIVATE minkv_core rapidcheck)
endif()

# GraphRAG 功能 + 性能 + 一致性演示
if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/tests/graph/demo_graphrag.cpp")
    add_executable(demo_graphrag tests/graph/demo_graphrag.cpp)
    target_link_libraries(demo_graphrag PRIVATE minkv_core)
endif()

# Store CRUD unit tests + PBT (Phase 1, rapidcheck)
if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/tests/graph/test_graph_store_phase1.cpp")
    add_executable(test_graph_store_phase1 tests/graph/test_graph_store_phase1.cpp)
    target_link_libraries(test_graph_store_phase1 PRIVATE minkv_core rapidcheck)
endif()

# Adjacency consistency PBT (Phase 2, rapidcheck)
if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/tests/graph/test_graph_store_phase2.cpp")
    add_executable(test_graph_store_phase2 tests/graph/test_graph_store_phase2.cpp)
    target_link_libraries(test_graph_store_phase2 PRIVATE minkv_core rapidcheck)
endif()

# MCP Server 功能模拟测试（不依赖 HTTP Server 和 OpenAI）
if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/tests/graph/test_mcp_simulation.cpp")
    add_executable(test_mcp_simulation tests/graph/test_mcp_simulation.cpp)
    target_link_libraries(test_mcp_simulation PRIVATE minkv_core)
endif()

# GraphRAG 准确性测试（手工语义向量，科技公司知识图谱）
if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/tests/graph/test_graphrag_accuracy.cpp")
    add_executable(test_graphrag_accuracy tests/graph/test_graphrag_accuracy.cpp)
    target_link_libraries(test_graphrag_accuracy PRIVATE minkv_core)
endif()

# GraphRAG 批量并发性能对比测试
if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/tests/graph/test_graphrag_batch_performance.cpp")
    add_executable(test_graphrag_batch_performance
        tests/graph/test_graphrag_batch_performance.cpp
    )
    target_link_libraries(test_graphrag_batch_performance PRIVATE minkv_core)
endif()

# ==========================================
# HTTP 服务层（依赖 nlohmann/json 与内嵌 httplib.h）
# ==========================================
if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/src/server/graph_http_server.cpp"
   OR EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/src/server/http_server.cpp")
    # 优先通过 find_package 找系统安装的版本（apt install nlohmann-json3-dev）
    # 找不到则自动通过 FetchContent 下载
    find_package(nlohmann_json QUIET)
    if(nlohmann_json_FOUND)
        message(STATUS "Found nlohmann_json: ${nlohmann_json_DIR}")
    else()
        message(STATUS "nlohmann_json not found, fetching via FetchContent...")
        include(FetchContent)
        FetchContent_Declare(
            nlohmann_json
            GIT_REPOSITORY https://github.com/nlohmann/json.git
            GIT_TAG v3.11.3
        )
        FetchContent_MakeAvailable(nlohmann_json)
    endif()
endif()

if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/src/server/http_server.cpp")
    add_library(minkv_http STATIC
        src/server/graph_http_handlers.cpp
        src/server/http_server.cpp
    )
    target_link_libraries(minkv_http PUBLIC minkv_core nlohmann_json::nlohmann_json)
endif()

if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/src/server/graph_http_server.cpp"
   AND TARGET minkv_http)
    add_executable(graph_http_server src/server/graph_http_server.cpp)
    target_link_libraries(graph_http_server PRIVATE minkv_http)
endif()

if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/tests/test_http_protocol_parity.cpp"
   AND TARGET minkv_http)
    add_executable(test_http_protocol_parity tests/test_http_protocol_parity.cpp)
    target_link_libraries(test_http_protocol_parity PRIVATE minkv_http)
endif()

# HTTP Server Example (Graph + Vector API)
if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/examples/http_server_example.cpp"
   AND TARGET minkv_http)
    add_executable(http_server_example examples/http_server_example.cpp)
    target_link_libraries(http_server_example PRIVATE minkv_http)
endif()

# ==========================================
# HNSW 索引与一致性测试 (ANN Index Tests)
# ==========================================
if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/tests/test_hnsw_index.cpp")
    add_executable(test_hnsw_index tests/test_hnsw_index.cpp)
    target_link_libraries(test_hnsw_index PRIVATE minkv_core)
endif()

if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/tests/test_vector_ann_index.cpp")
    add_executable(test_vector_ann_index tests/test_vector_ann_index.cpp)
    target_link_libraries(test_vector_ann_index PRIVATE minkv_core)
endif()

if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/tests/test_ann_consistency.cpp")
    add_executable(test_ann_consistency tests/test_ann_consistency.cpp)
    target_link_libraries(test_ann_consistency PRIVATE minkv_core)
endif()

if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/tests/test_clear_durability.cpp")
    add_executable(test_clear_durability tests/test_clear_durability.cpp)
    target_link_libraries(test_clear_durability PRIVATE minkv_core)
endif()

if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/tests/test_ann_ghost.cpp")
    add_executable(test_ann_ghost tests/test_ann_ghost.cpp)
    target_link_libraries(test_ann_ghost PRIVATE minkv_core)
endif()

if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/tests/test_ann_enable_window.cpp")
    add_executable(test_ann_enable_window tests/test_ann_enable_window.cpp)
    target_link_libraries(test_ann_enable_window PRIVATE minkv_core)
endif()

if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/tests/test_ann_retire_window.cpp")
    add_executable(test_ann_retire_window tests/test_ann_retire_window.cpp)
    target_link_libraries(test_ann_retire_window PRIVATE minkv_core)
endif()

# ==========================================
# 持久化与快照一致性测试
# ==========================================
if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/tests/test_wal_cleanup.cpp")
    add_executable(test_wal_cleanup tests/test_wal_cleanup.cpp)
    target_link_libraries(test_wal_cleanup PRIVATE minkv_core)
endif()

if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/tests/test_wal_replay_order.cpp")
    add_executable(test_wal_replay_order tests/test_wal_replay_order.cpp)
    target_link_libraries(test_wal_replay_order PRIVATE minkv_core)
endif()

if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/tests/test_ttl_persistence.cpp"
   AND TARGET minkv_http)
    add_executable(test_ttl_persistence tests/test_ttl_persistence.cpp)
    target_link_libraries(test_ttl_persistence PRIVATE minkv_http)
endif()

if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/tests/test_eviction_durability.cpp")
    add_executable(test_eviction_durability tests/test_eviction_durability.cpp)
    target_link_libraries(test_eviction_durability PRIVATE minkv_core)
endif()

if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/tests/test_persistence_order.cpp")
    add_executable(test_persistence_order tests/test_persistence_order.cpp)
    target_link_libraries(test_persistence_order PRIVATE minkv_core)
endif()

if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/tests/test_snapshot_integrity.cpp")
    add_executable(test_snapshot_integrity tests/test_snapshot_integrity.cpp)
    target_link_libraries(test_snapshot_integrity PRIVATE minkv_core)
endif()

if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/tests/test_persistence_lifecycle.cpp")
    add_executable(test_persistence_lifecycle tests/test_persistence_lifecycle.cpp)
    target_link_libraries(test_persistence_lifecycle PRIVATE minkv_core)
endif()

# ==========================================
# HNSW 与 KV 性能基准测试
# ==========================================
if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/tests/benchmark_hnsw.cpp")
    add_executable(benchmark_hnsw tests/benchmark_hnsw.cpp)
    target_link_libraries(benchmark_hnsw PRIVATE minkv_core)
endif()

if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/tests/benchmark_kv_overhead.cpp")
    add_executable(benchmark_kv_overhead tests/benchmark_kv_overhead.cpp)
    target_link_libraries(benchmark_kv_overhead PRIVATE minkv_core)
endif()
