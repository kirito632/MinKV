#pragma once

#include <climits>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "../base/thread_pool.h"
#include "../core/sharded_cache.h"
#include "graph_types.h"

namespace minkv {
namespace graph {

/**
 * GraphKVStore — 底层 KV 存储的类型别名
 *
 * 整个图（节点、边、邻接表、embedding）都存在同一个
 * ShardedCache<string, string> 实例里，通过 Key 前缀区分数据类型：
 *
 *   n:{node_id}              -> Node 二进制序列化
 *   e:{src}:{dst}:{label}    -> Edge 二进制序列化
 *   adj:out:{node_id}        -> 出边邻接表 JSON 数组
 *   adj:in:{node_id}         -> 入边邻接表 JSON 数组
 *   vec:{node_id}            -> embedding raw bytes (float[])
 *   ec:{src}:{dst}           -> 边计数器（uint64_t 十进制字符串）
 *                              记录 (src, dst) 之间的边数量，
 *                              用于 DeleteEdge O(1)
 * 判断是否还有同对节点的其他边
 */
using GraphKVStore = minkv::db::ShardedCache<std::string, std::string>;

/**
 * GraphContext — 同一底层 KV 存储上多个 GraphStore 共享的图上下文
 *
 * 持有共享 KV、图级读写锁、节点与边计数、配额及待修复标志。
 * 通过 GraphContext::forStore(kv) 按 shared_ptr 所有权维护弱引用注册表，
 * 避免在注册表锁内访问 KV；上下文释放后再次创建会从存储重新校验计数。
 */
class GraphContext {
 public:
  static std::shared_ptr<GraphContext> forStore(
      const std::shared_ptr<GraphKVStore>& kv);

  std::shared_ptr<GraphKVStore> kv() const { return kv_; }
  std::shared_mutex& mutex() const { return mutex_; }

  size_t nodeCount() const;
  size_t edgeCount() const;
  size_t maxNodes() const;
  size_t maxEdges() const;
  bool needsRepair() const;

  void setQuotas(size_t max_nodes, size_t max_edges);
  void syncCountsFromStoreLocked();

 private:
  friend class GraphStore;
  explicit GraphContext(std::shared_ptr<GraphKVStore> kv);
  void ensureInitialized();

  std::shared_ptr<GraphKVStore> kv_;
  mutable std::shared_mutex mutex_;
  std::once_flag init_once_;
  size_t node_count_{0};
  size_t edge_count_{0};
  size_t max_nodes_{0};
  size_t max_edges_{0};
  bool needs_repair_{false};
};

/**
 * GraphStore — 图数据库的顶层接口
 *
 * 职责：
 *   1. 把图操作（AddNode、AddEdge、KHopNeighbors 等）翻译成 KV 的
 * put/get/remove
 *   2. 调用 GraphSerializer 完成结构体与字节流的互转
 *   3. 维护邻接表的一致性（AddEdge 时同步更新 adj:out / adj:in）
 *
 * 分阶段实现：
 *   Node/Edge CRUD（本文件已完成）
 *   邻接表维护（AddEdge/DeleteEdge 补全邻接表更新）
 *   K-hop BFS、路径查询
 *   Embedding 存取、向量检索、GraphRAG
 */
class GraphStore {
public:
  /**
   * 构造函数：基于共享 GraphContext 创建图存储实例
   *
   * @param context    共享图上下文（不可为空）
   * @param n_threads  并发 BFS/检索的线程池大小，默认 hardware_concurrency
   *                   传 0 或 1 时退化为串行（不启动线程池）
   */
  explicit GraphStore(std::shared_ptr<GraphContext> context,
                      size_t n_threads = std::thread::hardware_concurrency());

  /**
   * 兼容构造函数：委托 GraphContext::forStore(kv) 获取共享上下文
   *
   * @param kv         底层 KV 存储
   * @param n_threads  并发 BFS/检索的线程池大小，默认 hardware_concurrency
   *                   传 0 或 1 时退化为串行（不启动线程池）
   */
  explicit GraphStore(std::shared_ptr<GraphKVStore> kv,
                      size_t n_threads = std::thread::hardware_concurrency());

  /** 返回当前实例绑定的共享 GraphContext */
  std::shared_ptr<GraphContext> context() const { return context_; }

  /**
   * 创建可靠图模式专用的禁止淘汰 KV 存储实例（kNoEviction）。
   * 允许每个分片按需增长，恢复时不套用普通 LRU 容量上限。
   */
  static std::shared_ptr<GraphKVStore> CreateReliableKVStore(
      size_t initial_capacity_per_shard = 64, size_t shard_count = 16);

  /** 测试钩子：在 GraphRAG 线程池 worker 执行读取前触发，用于验证调用线程未持图锁 */
  void setWorkerHookForTest(std::function<void()> hook);

  /** 测试钩子：在 AddEdge 的指定中间阶段注入单次故障 */
  enum class AddEdgeFailStage : uint8_t {
    kNone,
    kAfterEdgePut,
    kMidAdjacencyUpdate,
    kBeforeEdgeCountUpdate,
  };
  void setAddEdgeFailStageForTest(AddEdgeFailStage stage);

  /** 校验邻接表、边计数与边记录是否一致；若不一致则标记 needsRepair 并返回 false */
  bool VerifyDerivedState();


  /** 添加节点；若 node_id 已存在则覆盖 */
  void AddNode(const Node &node);

  /** 查询节点；不存在返回 std::nullopt */
  std::optional<Node> GetNode(const std::string &node_id) const;

  /**
   * 更新节点属性
   * 只覆盖 n:{node_id} 这个 Key，不会动邻接表（adj:）和 embedding（vec:）
   */
  void UpdateNode(const Node &node);

  /**
   * 删除节点
   * 同时删除：节点数据(n:)、embedding(vec:)、以及该节点在所有邻居邻接表中的条目
   */
  void DeleteNode(const std::string &node_id);


  /**
   * 添加有向边
   * 只写边数据；补全邻接表更新（adj:out / adj:in）
   */
  void AddEdge(const Edge &edge);

  /** 查询边；不存在返回 std::nullopt */
  std::optional<Edge> GetEdge(const std::string &src_id,
                              const std::string &dst_id,
                              const std::string &label) const;

  /**
   * 删除边
   * 只删边数据；补全邻接表清理
   */
  void DeleteEdge(const std::string &src_id,
                  const std::string &dst_id,
                  const std::string &label);


  /** 返回 node_id 的所有出边邻居（直接读 adj:out:{node_id}） */
  std::vector<std::string> GetOutNeighbors(const std::string &node_id) const;

  /** 返回 node_id 的所有入边前驱（直接读 adj:in:{node_id}） */
  std::vector<std::string> GetInNeighbors(const std::string &node_id) const;


  /**
   * K-hop BFS 遍历
   *
   * 从 start_id 出发，沿有向边最多走 k 步，返回所有可达节点及其跳数。
   * 返回值：{node_id -> hop_distance}，不含起始节点自身。
   * k=0 时返回空 map。
   */
  std::unordered_map<std::string, int> KHopNeighbors(const std::string &start_id,
                                                     int k) const;

  /**
   * 最短路径查询（BFS）
   *
   * 返回从 src_id 到 dst_id 的节点序列（含首尾）。
   * src_id == dst_id 时返回 {src_id}。
   * 无路径或超出 max_hops 时返回空列表。
   */
  std::vector<std::string> FindPath(const std::string &src_id,
                                    const std::string &dst_id,
                                    int max_hops = INT_MAX) const;


  /**
   * 存储节点的 embedding 向量
   * 格式：float[] 的 raw bytes，与 VectorOps::Serialize 兼容
   */
  void SetNodeEmbedding(const std::string &node_id, const std::vector<float> &embedding);

  /**
   * 读取节点的 embedding 向量
   * 不存在时返回空 vector
   */
  std::vector<float> GetNodeEmbedding(const std::string &node_id) const;

  /**
   * 启用图层专属的余弦 HNSW 向量索引（仅覆盖本层 vec: 前缀键）。
   * 由图层向底层 KV 注册命名索引，底层分片缓存本身不感知图前缀。
   */
  bool EnableVectorIndex(const GraphKVStore::AnnConfig &config);
  bool EnableVectorIndex(size_t dim,
                         size_t M = 16,
                         size_t M0 = 32,
                         size_t ef_construction = 200,
                         size_t ef_search = 64,
                         double compact_ratio = 0.3);

  /** 关闭图层余弦 HNSW 向量索引，回退至逐分片精确扫描 */
  void DisableVectorIndex();

  /** 查询图层余弦 HNSW 向量索引是否已启用 */
  bool IsVectorIndexEnabled() const;

  /**
   * 仅通过图层命名余弦 ANN 索引检索相似节点；未启用或维度不匹配时返回 std::nullopt。
   */
  std::optional<std::vector<std::pair<std::string, float>>> SearchSimilarNodesAnn(
      const std::vector<float> &query_embedding, int top_k) const;

  /**
   * 向量相似度检索（余弦相似度，AVX2 加速）
   *
   * 优先使用图层命名余弦 ANN 索引，否则逐分片提取 vec: 候选并在锁外评分。
   * 返回值：{node_id, cosine_similarity}，按相似度降序排列。
   * 维度不匹配的节点会被跳过。
   */
  std::vector<std::pair<std::string, float>> SearchSimilarNodes(
      const std::vector<float> &query_embedding, int top_k) const;


  /**
   * GraphRAG 两阶段查询
   *
   * SearchSimilarNodes 找到 vector_top_k 个入口节点
   * 对每个入口节点做 KHopNeighbors(hop_depth) 扩展上下文
   * 加载所有涉及节点的完整属性，去重后返回
   * 返回顺序：向量入口按相似度降序在前；扩展节点按最短 hop、node_id 排序。
   *
   * 用途：把图结构知识注入 LLM 的 prompt，提升回答质量
   */
  std::vector<Node> GraphRAGQuery(const std::vector<float> &query_embedding,
                                  int vector_top_k,
                                  int hop_depth) const;

  /**
   * GraphRAG 两阶段查询 (批量并发版)
   *
   * @param query_embeddings  批量查询向量，每个向量代表一个待检索的实体
   * @param vector_top_k      每个向量检索的入口节点数
   * @param hop_depth         图遍历深度
   * @return                  合并去重后的节点列表；入口按 query 输入顺序在前，扩展节点
   *                          按最短 hop、node_id 排序
   *
   * 核心流程:
   *  1. 并发向量检索: 对每个 query_embedding 并发调用 SearchSimilarNodes
   *  2. 结果合并: 按 query 输入顺序合并并去重入口节点
   *  3. 并发图遍历: 对所有入口节点并发执行 KHopNeighbors
   */
  std::vector<Node> GraphRAGQuery(const std::vector<std::vector<float>> &query_embeddings,
                                  int vector_top_k,
                                  int hop_depth) const;


  /**
   * 重建邻接表（崩溃恢复用）
   *
   * 扫描所有 e: 前缀的 Key，从边数据重新构建 adj:out / adj:in。
   * 用于进程崩溃后邻接表与边数据不一致的修复场景。
   */
  void RebuildAdjacencyList();

private:
  friend class GraphContext;
  std::shared_ptr<GraphContext> context_;
  std::shared_ptr<GraphKVStore> kv_;  // 底层 KV 存储（与 context_->kv() 相同）

  // 并发 BFS 线程池
  // n_threads <= 1 时为 nullptr，退化为串行
  std::unique_ptr<minkv::base::ThreadPool> thread_pool_;

  // 测试钩子（仅用于并发测试在 worker 入口暂停）
  mutable std::mutex worker_hook_mutex_;
  std::function<void()> worker_hook_;
  void invokeWorkerHookForTest() const;

  std::atomic<AddEdgeFailStage> add_edge_fail_stage_ {AddEdgeFailStage::kNone};
  void maybeFailAddEdgeForTest(AddEdgeFailStage stage);
  void ensureNotNeedsRepairLocked() const;

  // 规则：node_id / label 中的 ':' 需要转义为 '\:'，防止 Key 解析歧义。
  // 例如 node_id="a:b" -> EscapeId 后变成 "a\:b"，拼出的 Key 不会被误分割。

  /** 对 id 中的 ':' 和 '\' 做转义 */
  static std::string EscapeId(const std::string &id);
  static std::string UnescapeId(const std::string &escaped);
  static bool ParseEdgeKey(const std::string &key,
                           std::string &src_out,
                           std::string &dst_out,
                           std::string &label_out);

  /** 节点数据 Key：n:{node_id} */
  static std::string NodeKey(const std::string &node_id);

  /** 边数据 Key：e:{src}:{dst}:{label} */
  static std::string EdgeKey(const std::string &src,
                             const std::string &dst,
                             const std::string &label);

  /** 出边邻接表 Key：adj:out:{node_id} */
  static std::string AdjOutKey(const std::string &node_id);

  /** 入边邻接表 Key：adj:in:{node_id} */
  static std::string AdjInKey(const std::string &node_id);

  /** Embedding Key：vec:{node_id} */
  static std::string VecKey(const std::string &node_id);

  static constexpr const char *kGraphVecIndexName = "graph:vec";
  static constexpr const char *kVecPrefix = "vec:";

  std::optional<std::vector<std::pair<std::string, float>>> SearchSimilarNodesAnnLocked(
      const std::vector<float> &query_embedding, int top_k) const;

  /**
   * @brief Exact scan over "vec:" keys (per-shard candidate extraction, lock-free scoring).
   *
   * SearchSimilarNodes uses it whenever the graph-owned cosine index is unavailable.
   */
  std::vector<std::pair<std::string, float>> SearchSimilarNodesExact(
      const std::vector<float> &query_embedding, int top_k) const;

  /**
   * 边计数器 Key：ec:{src}:{dst}
   *
   * 用于 O(1) 判断 (src, dst) 之间是否还有其他 label 的边，
   * 避免 DeleteEdge 全表扫描。
   * Value 是 uint64_t 的十进制字符串，通过 update_in_place 原子增减。
   */
  static std::string EdgeCountKey(const std::string &src, const std::string &dst);


  /** 从 KV 读取邻接表并反序列化；Key 不存在时返回空列表 */
  std::vector<std::string> LoadAdjList(const std::string &kv_key) const;

  /** 将邻接表序列化后写入 KV */
  void SaveAdjList(const std::string &kv_key, const std::vector<std::string> &list);

  /** 向邻接表追加一个 id（自动去重） */
  void AdjListAdd(const std::string &kv_key, const std::string &id);

  /** 从邻接表移除一个 id；列表变空时删除整个 Key */
  void AdjListRemove(const std::string &kv_key, const std::string &id);


  /**
   * 原子递增边计数器（update_in_place 保证并发安全）
   * 在 AddEdge 时调用。
   */
  void IncrementEdgeCount(const std::string &src, const std::string &dst);

  /**
   * 原子递减边计数器，返回递减后的值
   * 在 DeleteEdge 时调用，返回 0 表示 (src,dst) 间已无其他边。
   */
  uint64_t DecrementEdgeCount(const std::string &src, const std::string &dst);
};

} // namespace graph
} // namespace minkv
