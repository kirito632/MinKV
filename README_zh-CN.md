# MinKV (FlashCache)

[![Language](https://img.shields.io/badge/Language-C++17-blue.svg)](https://en.cppreference.com/w/cpp/compiler_support)
[![License](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)
[![Platform](https://img.shields.io/badge/Platform-Linux-lightgrey.svg)]()

*其他语言版本: [English](README.md) | [简体中文](README_zh-CN.md)*

专为 C++ 应用设计的高性能并发内存 KV 存储，支持 WAL 持久化、SIMD 加速向量检索，以及面向 **GraphRAG** 场景的图数据库层。

---

## 🚀 核心特性

- **极致并发** — Sharded Locking 架构（当前 comprehensive benchmark 使用 128 个独立分片），大幅减少多线程锁竞争。
- **读多写少优化** — `std::shared_mutex` 读写锁配合 **Lazy LRU Promotion**，99% 的 `get` 操作近乎无锁。
- **工业级可靠性** — 支持 TTL 自动过期、容量上限、LRU 淘汰，以及带 Group Commit 的 **WAL 持久化**，保证崩溃一致性。
- **SIMD 加速向量检索** — AVX2 优化的余弦相似度计算，高维 Embedding 场景 4.58 倍加速。
- **Graph-on-KV + GraphRAG** — 基于 ShardedCache 构建的图数据库层：Node/Edge CRUD、K-hop BFS 遍历、两阶段 GraphRAG 查询引擎（向量检索 → 并发 BFS 扩展）。
- **零拷贝接口** — 基于 `std::string_view` 和移动语义设计，消除不必要的内存拷贝。

---

## 🛠 快速开始与构建

使用 CMake 构建（C++17，开启 AVX2/FMA；公共实现单次编译为静态库 `minkv_core`，可选 HTTP 层封装为 `minkv_http`）：

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Debug
cmake --build build --target test_vector_integration -j2
./build/bin/test_vector_integration
```

在目标中链接 `minkv_core` 并包含 `core/sharded_cache.h`（或 `core/minkv.h`）：

```cpp
#include "core/sharded_cache.h"
#include <string>
#include <iostream>

int main() {
    // 每个分片最多保存 1000 个条目，共 16 个分片
    minkv::db::ShardedCache<std::string, std::string> cache(1000, 16);

    // 写入数据（TTL 单位：毫秒；0 表示永不过期，负数或溢出抛 std::invalid_argument）
    cache.put("user:1001", "Robinson", 5000); // 5秒后过期

    // 读取数据
    auto value = cache.get("user:1001");
    if (value) {
        std::cout << "Found: " << *value << std::endl;
    } else {
        std::cout << "Not found or expired" << std::endl;
    }

    // 默认线程安全，无需额外加锁
    return 0;
}
```

---

## 📊 性能摘要

测试环境：腾讯云上海区，4核8线程，Ubuntu 22.04，g++ 11，编译参数 `-O2 -march=native -mavx2 -mfma`。完整压测数据和图表见 [`docs/tests/comprehensive_benchmark.md`](docs/tests/comprehensive_benchmark.md)。

| 场景 | 结果 |
| :--- | :--- |
| KV R90W10 hit-heavy | **2415万 QPS**（256分片，8线程） |
| KV R90W10 miss-heavy | **2011万 QPS**（128分片，8线程） |
| P99 延迟 | **2.40 μs** hit-heavy / **4.13 μs** miss-heavy |
| WAL ON | **1413万 QPS**，约 **32.8%** 吞吐损耗 |
| SIMD L2 distance | **4.58x** AVX2 加速 |

---

## 🔍 向量检索（HNSW）

`ShardedCache` 内置一套 HNSW 索引（`src/vector/`），默认关闭，用
`enableAnnIndex(dim, ...)` 开启。每个索引实例固定一种度量（L2 或余弦），
支持 tombstone 删除与自动压缩，建图可并行。设计、实测与踩坑记录见
[docs/HNSW_DESIGN.md](docs/HNSW_DESIGN.md)。

核心结果（10 万条真实文本 embedding，256 维，`potion-base-8M`，L2 归一化，
每组 3 次取中位）：

| 配置 | recall@10 | P50 | 建图 | 索引内存 |
|---|---|---|---|---|
| 精确扫描（连续数组） | 1.0000 | 4.15 ms | — | — |
| M=16, ef=32 | 0.9780 | 0.169 ms | 33.5 s | 113 MB |
| M=16, ef=64 | 0.9870 | 0.282 ms | 33.5 s | 113 MB |
| M=24, ef=64 | 0.9905 | 0.363 ms | 54.1 s | 120 MB |
| M=32, ef=64 | 0.9935 | 0.428 ms | 81.0 s | 126 MB |

两点必须和表一起说：这组语料上「提 ef_search」比「提 M」更划算；而在对抗性的
均匀分布数据上，一旦要求 0.95 召回，HNSW 反而可能比暴力扫描更慢。两者都在设计
文档里量化过，这里不再展开。

## 🕸 Graph-on-KV 与 GraphRAG

MinKV 在 `ShardedCache<string, string>` 之上提供 Graph-on-KV 层，节点、边、邻接表和 Embedding 共用同一个 KV 实例。它适合用作轻量知识图谱存储，或在 GraphRAG 场景中执行“向量检索 -> K-hop 图扩展”的两阶段查询。

```cpp
#include "graph/graph_store.h"
#include "core/sharded_cache.h"

using namespace minkv::graph;
using GraphKVStore = minkv::db::ShardedCache<std::string, std::string>;

auto kv = GraphStore::CreateReliableKVStore(65536, 16); // kNoEviction，避免图元数据被隐式淘汰
GraphStore gs(kv); // 同一 KV 上共享 GraphContext::forStore(kv)

gs.AddNode({"Elon_Musk", R"({"role":"CEO"})"});
gs.AddNode({"SpaceX",    R"({"type":"company"})"});
gs.AddNode({"Starship",  R"({"type":"rocket"})"});

gs.AddEdge({"Elon_Musk", "SpaceX",  "founded"});
gs.AddEdge({"SpaceX",    "Starship", "product"});

// 可选：由 GraphStore 独立管理的余弦 HNSW 索引加速
// gs.EnableVectorIndex(dim);
auto results = gs.GraphRAGQuery(query_vec, /*top_k=*/3, /*hop_depth=*/2);
```

GraphRAG 返回时先列出向量检索入口（按相似度降序），再列出扩展节点（按最短 hop
距离、节点 ID 排序）；不会截断扩展结果。

关键实现包括二进制邻接表、共享 `GraphContext` 读写锁、`kNoEviction` 可靠图模式与节点/边配额（`SetQuota`）、线程池并发 BFS，以及崩溃后可通过 `RebuildAdjacencyList()` 重建邻接关系。GraphRAG 对照实验和运行方式见 [`docs/tests/graph_function_test.md`](docs/tests/graph_function_test.md)。

---

## 🔒 持久化、HTTP 与日志契约

- **TTL 与持久化生命周期**：
  - `ttl_ms == 0` 表示永不过期；负数或溢出在 C++ 层抛 `std::invalid_argument`，HTTP 层返回 `400`。内存采用 `steady_clock` 原生精度（`now >= deadline`），磁盘保存 Unix 毫秒期限（兼容 WAL/快照 v1 与 v2 读取），过期覆盖不会在恢复时复活旧值。
  - `MinKV::enablePersistence`、`disablePersistence`、`recoverFromDisk` 与 `createSnapshot` 均通过异常传播错误（非空切换目录、未恢复历史目录前写入等抛 `std::logic_error`；磁盘/恢复失败抛 `std::runtime_error`）。析构不抛异常，需确认关闭刷盘结果时请显式调用 `disablePersistence()`。
  - **已知边界**：仅自动修复最新活动 WAL 文件末尾可确认的截断残片；封闭文件残缺、中段损坏、校验和错误和 I/O 错误会中止恢复并保留原始文件。淘汰写（`DELETE` + `PUT`）与多键图更新不提供跨键断电原子性。
- **HTTP 服务入口**（`minkv_http`）：
  - `HttpServer`（默认端口 `8080`：`/kv/*`、`/vector/*`、可选 `/graph/*`、`/health`）与 `graph_http_server`（默认端口 `8081`：`/graph/*`、`/health`）复用同一套图请求处理实现（`src/server/graph_http_handlers.{h,cpp}`），均支持单向量（`query_embedding`）和批量（`query_embeddings`）`/graph/rag_query` 以及一致的 HTTP `400` 校验。
  - 保留差异：默认端口（`8080` vs `8081`）、暴露路由范围，以及 `/health` 的 `"service"` 字段（`"MinKV Vector Database"` vs `"MinKV Graph HTTP Server"`）。
  - `POST /vector/put` 为兼容 MCP 客户端接受可选 `metadata`（字符串/对象/null），但裸向量存储不持久化该字段（返回 `"metadata_persisted": false`）；结构化属性请使用 `/graph/add_node` 的 `properties_json` 或独立 KV 键。
- **统一日志**：
  - 异步文件日志默认关闭，需显式调用 `minkv::base::AsyncLogger::enableFileLogging(basename)` 启用（未启用时占用 0 字节缓冲、不创建 `minkv.log`；核心 `WARN`/`ERROR`/`FATAL` 经统一格式输出到 `stderr` 或自定义 sink；`disableFileLogging()`/`stop()` 保证刷盘并释放缓冲区）。

### 核心收敛中的 C++ 破坏性接口变更

- 持久化写入使用 `MinKV::enablePersistence` 或 `ShardedCache::enable_persistence`。组提交统一负责追加、刷盘与轮转。独立 WAL 写接口、后台同步控制、缓冲区大小查询和 `clear_all` 没有直接替代入口。
- 离线检查使用 `WriteAheadLog(dir).list_wal_files()` 与 `scanFile(path)`，使用记录前先检查扫描状态。枚举失败会抛异常。`read_file` 已弃用，宽松聚合读取接口 `read_all`、`read_after_snapshot` 和 `ShardedCache::read_wal_after_lsn` 已移除。
- 首次变更前通过 `MinKV::recoverFromDisk()` 或 `SimpleCheckpointManager::recover_from_disk()` 恢复，未变更时可重复调用。缓存的严格 WAL 读取、恢复守卫与状态发布仅供内部使用，不能直接重置 LSN。`WriteAheadLog::read_after_snapshot_strict` 可能截断残片，仅限独占文件时使用。
- C++ 健康检查占位接口和淘汰降级计数没有等价替代，HTTP `/health` 仍提供存活检查。请移除对 `peak_qps`、`rotated_wal_path`、`CommitRequest::timestamp`、`avgLatency`、`enable_compression`、`write_buffer_size`、`compression_ratio` 和 `GCM_LATENCY_TRACE` 的引用。过期统计 `avg_check_time` 现为每轮实际检查耗时的平均毫秒数，不含等待时间。

---

## 🏗 架构设计

### 为什么 `std::map` + `mutex` 慢？

单把全局互斥锁迫使所有线程串行化。高并发下线程大部分时间都在等锁，这就是 **Lock Contention（锁竞争）**，高并发系统的首要瓶颈。

### MinKV 的解法

**1. 分片（Sharding）**  
按 Hash 将 key 分散到多个独立 Bucket，每个 Bucket 有独立的锁，访问不同 key 的线程互不阻塞。当前 O2 comprehensive benchmark 使用 128 个默认分片，分片扩展测试中 1→256 分片最高提升约 **16x**。

**2. 读写锁（Reader-Writer Lock）**  
真实缓存流量约 99% 是读。`std::shared_mutex` 允许多个读者同时进入，只有写者需要独占，这是实现高读吞吐的基础。

**3. Lazy LRU Promotion**  
传统 LRU 每次读取都要修改链表（本质是写操作）。MinKV 引入 Lazy Promotion：1秒内重复访问不移动链表，将 99% 的 `get` 还原为纯读锁操作，彻底释放读写锁的威力。

**4. Group Commit WAL**  
后台线程按批次合并 WAL entry，并在每个 batch 中执行 `append + fsync`。当前 8 线程 R90W10 miss-heavy 下 WAL ON 达 **1413万 QPS**，较纯内存下降 **32.8%**。

---

## 📁 项目结构

```
MinKV/
├── src/
│   ├── core/           # ShardedCache、LRU、过期管理
│   ├── persistence/    # WAL、Checkpoint、Recovery
│   ├── vector/         # SIMD 加速向量运算
│   ├── graph/          # Graph-on-KV 层（GraphStore、序列化、类型定义）
│   └── base/           # 线程池、日志、工具类
├── tests/              # 单元测试、集成测试与基准测试
│   └── graph/          # 图单元测试、PBT、GraphRAG 准确性测试
├── mcp_server_go/      # Go MCP Server（Cursor/Claude 接入）
├── docs/
│   ├── images/         # 压测图表
│   └── tests/          # 详细测试报告
└── scripts/            # 图表生成、构建脚本
```

---

**License**: MIT | **Author**: Robinson
