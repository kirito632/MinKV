#include "graph_store.h"

#include <algorithm>  // std::find, std::reverse
#include <cstring>    // std::memcpy
#include <future>     // std::future（线程池 submit 返回值）
#include <mutex>
#include <queue>  // std::queue（BFS 用）
#include <stdexcept>
#include <unordered_set>

#include "../base/thread_pool.h"
#include "graph_serializer.h"

namespace minkv {
namespace graph {

namespace {

struct ContextRegistryEntry {
  std::weak_ptr<GraphKVStore> kv;
  std::weak_ptr<GraphContext> ctx;
};

struct ContextRegistry {
  std::mutex mutex;
  std::vector<ContextRegistryEntry> entries;
};

ContextRegistry& getContextRegistry() {
  static ContextRegistry* registry = new ContextRegistry();
  return *registry;
}

}  // namespace

GraphContext::GraphContext(std::shared_ptr<GraphKVStore> kv) : kv_(std::move(kv)) {}

std::shared_ptr<GraphContext> GraphContext::forStore(
    const std::shared_ptr<GraphKVStore>& kv) {
  if (!kv) {
    throw std::invalid_argument("GraphContext::forStore: kv must not be null");
  }

  std::shared_ptr<GraphContext> result;
  {
    auto& reg = getContextRegistry();
    std::lock_guard<std::mutex> lock(reg.mutex);

    auto write_it = reg.entries.begin();
    for (auto it = reg.entries.begin(); it != reg.entries.end(); ++it) {
      if (it->kv.expired() || it->ctx.expired()) {
        continue;
      }
      if (!result && !it->kv.owner_before(kv) && !kv.owner_before(it->kv)) {
        result = it->ctx.lock();
      }
      if (write_it != it) {
        *write_it = std::move(*it);
      }
      ++write_it;
    }
    reg.entries.erase(write_it, reg.entries.end());

    if (!result) {
      result = std::shared_ptr<GraphContext>(new GraphContext(kv));
      reg.entries.push_back(ContextRegistryEntry{kv, result});
    }
  }

  // 注册表锁外校验并同步节点/边计数，避免在注册表锁内访问 KV。
  result->ensureInitialized();
  return result;
}

void GraphContext::ensureInitialized() {
  std::call_once(init_once_, [this]() {
    std::unique_lock<std::shared_mutex> lock(mutex_);
    syncCountsFromStoreLocked();
  });
}

void GraphContext::syncCountsFromStoreLocked() {
  size_t nodes = 0;
  size_t edges = 0;
  bool consistent = true;

  std::unordered_map<std::string, uint64_t> expected_ec;
  std::unordered_map<std::string, std::unordered_set<std::string>> expected_out;
  std::unordered_map<std::string, std::unordered_set<std::string>> expected_in;

  std::unordered_map<std::string, std::string> actual_ec_raw;
  std::unordered_map<std::string, std::string> actual_out_raw;
  std::unordered_map<std::string, std::string> actual_in_raw;

  auto all_data = kv_->export_all_data();
  for (const auto& [k, v] : all_data) {
    if (k.size() >= 2 && k[0] == 'n' && k[1] == ':') {
      ++nodes;
    } else if (k.size() >= 2 && k[0] == 'e' && k[1] == ':') {
      try {
        Edge e = GraphSerializer::DeserializeEdge(v);
        ++edges;
        ++expected_ec[GraphStore::EdgeCountKey(e.src_id, e.dst_id)];
        expected_out[GraphStore::AdjOutKey(e.src_id)].insert(e.dst_id);
        expected_in[GraphStore::AdjInKey(e.dst_id)].insert(e.src_id);
      } catch (const std::exception&) {
        consistent = false;
      }
    } else if (k.size() >= 3 && k[0] == 'e' && k[1] == 'c' && k[2] == ':') {
      actual_ec_raw.emplace(k, v);
    } else if (k.size() >= 8 && k.compare(0, 8, "adj:out:") == 0) {
      actual_out_raw.emplace(k, v);
    } else if (k.size() >= 7 && k.compare(0, 7, "adj:in:") == 0) {
      actual_in_raw.emplace(k, v);
    }
  }

  // 校验边计数器 ec:{src}:{dst}
  if (actual_ec_raw.size() != expected_ec.size()) {
    consistent = false;
  } else {
    for (const auto& [ec_key, expected_cnt] : expected_ec) {
      auto it = actual_ec_raw.find(ec_key);
      if (it == actual_ec_raw.end()) {
        consistent = false;
        break;
      }
      try {
        size_t pos = 0;
        const uint64_t parsed = std::stoull(it->second, &pos);
        if (pos != it->second.size() || parsed != expected_cnt) {
          consistent = false;
          break;
        }
      } catch (const std::exception&) {
        consistent = false;
        break;
      }
    }
  }

  auto check_adj_map =
      [](const std::unordered_map<std::string, std::string>& actual_raw,
         const std::unordered_map<std::string, std::unordered_set<std::string>>&
             expected) -> bool {
    if (actual_raw.size() != expected.size()) {
      return false;
    }
    for (const auto& [adj_key, expected_set] : expected) {
      auto it = actual_raw.find(adj_key);
      if (it == actual_raw.end()) {
        return false;
      }
      try {
        auto list = GraphSerializer::DeserializeAdjList(it->second);
        if (list.size() != expected_set.size()) {
          return false;
        }
        std::unordered_set<std::string> actual_set(list.begin(), list.end());
        if (actual_set != expected_set) {
          return false;
        }
      } catch (const std::exception&) {
        return false;
      }
    }
    return true;
  };

  if (consistent && !check_adj_map(actual_out_raw, expected_out)) {
    consistent = false;
  }
  if (consistent && !check_adj_map(actual_in_raw, expected_in)) {
    consistent = false;
  }

  node_count_ = nodes;
  edge_count_ = edges;
  needs_repair_ = !consistent;
}

size_t GraphContext::nodeCount() const {
  std::shared_lock<std::shared_mutex> lock(mutex_);
  return node_count_;
}

size_t GraphContext::edgeCount() const {
  std::shared_lock<std::shared_mutex> lock(mutex_);
  return edge_count_;
}

size_t GraphContext::maxNodes() const {
  std::shared_lock<std::shared_mutex> lock(mutex_);
  return max_nodes_;
}

size_t GraphContext::maxEdges() const {
  std::shared_lock<std::shared_mutex> lock(mutex_);
  return max_edges_;
}

bool GraphContext::needsRepair() const {
  std::shared_lock<std::shared_mutex> lock(mutex_);
  return needs_repair_;
}

void GraphContext::setQuotas(size_t max_nodes, size_t max_edges) {
  std::unique_lock<std::shared_mutex> lock(mutex_);
  max_nodes_ = max_nodes;
  max_edges_ = max_edges;
}

GraphStore::GraphStore(std::shared_ptr<GraphContext> context, size_t n_threads)
    : context_(std::move(context)) {
  if (!context_ || !context_->kv()) {
    throw std::invalid_argument("GraphStore: context must not be null");
  }
  kv_ = context_->kv();
  if (n_threads > 1) {
    thread_pool_ = std::make_unique<minkv::base::ThreadPool>(n_threads);
  }
}

GraphStore::GraphStore(std::shared_ptr<GraphKVStore> kv_store, size_t n_threads)
    : GraphStore(GraphContext::forStore(kv_store), n_threads) {}

std::shared_ptr<GraphKVStore> GraphStore::CreateReliableKVStore(
    size_t initial_capacity_per_shard, size_t shard_count) {
  return std::make_shared<GraphKVStore>(
      initial_capacity_per_shard, shard_count, minkv::db::EvictionPolicy::kNoEviction);
}

void GraphStore::setWorkerHookForTest(std::function<void()> hook) {
  std::lock_guard<std::mutex> lock(worker_hook_mutex_);
  worker_hook_ = std::move(hook);
}

void GraphStore::invokeWorkerHookForTest() const {
  std::function<void()> hook;
  {
    std::lock_guard<std::mutex> lock(worker_hook_mutex_);
    hook = worker_hook_;
  }
  if (hook) {
    hook();
  }
}

void GraphStore::setAddEdgeFailStageForTest(AddEdgeFailStage stage) {
  add_edge_fail_stage_.store(stage, std::memory_order_release);
}

void GraphStore::maybeFailAddEdgeForTest(AddEdgeFailStage stage) {
  AddEdgeFailStage expected = stage;
  if (add_edge_fail_stage_.compare_exchange_strong(
          expected, AddEdgeFailStage::kNone, std::memory_order_acq_rel)) {
    throw std::runtime_error("GraphStore: injected mid-operation AddEdge failure");
  }
}

void GraphStore::ensureNotNeedsRepairLocked() const {
  if (context_->needs_repair_) {
    throw std::runtime_error(
        "GraphStore: derived graph state needs repair; call RebuildAdjacencyList()");
  }
}

bool GraphStore::VerifyDerivedState() {
  std::unique_lock<std::shared_mutex> lock(context_->mutex_);
  context_->syncCountsFromStoreLocked();
  return !context_->needs_repair_;
}

// Key 构造辅助函数
//
// 为什么需要转义？
//   Key 格式是 "prefix:part1:part2:..."，用 ':' 分隔各段。
//   如果 node_id 本身含有 ':'，直接拼接会导致 Key 解析歧义。
//   解决方案：把 id 中的 ':' 替换为 '\:'，把 '\' 替换为 '\\'。
//
// 例：node_id = "user:123"
//   EscapeId  -> "user\:123"
//   NodeKey   -> "n:user\:123"   （只有一个 ':' 分隔符，不会被误分割）

std::string GraphStore::EscapeId(const std::string &id) {
  std::string out;
  out.reserve(id.size());
  for (char c : id) {
    if (c == ':') {
      out += '\\';
      out += ':';
    }  // ':' -> '\:'
    else if (c == '\\') {
      out += '\\';
      out += '\\';
    }  // '\' -> '\\'
    else {
      out += c;
    }
  }
  return out;
}

std::string GraphStore::UnescapeId(const std::string &escaped) {
  std::string out;
  out.reserve(escaped.size());
  for (size_t i = 0; i < escaped.size(); ++i) {
    if (escaped[i] == '\\' && i + 1 < escaped.size()) {
      ++i;
      out += escaped[i];
    } else {
      out += escaped[i];
    }
  }
  return out;
}

bool GraphStore::ParseEdgeKey(const std::string &key,
                              std::string &src_out,
                              std::string &dst_out,
                              std::string &label_out) {
  if (key.size() < 4 || key[0] != 'e' || key[1] != ':') {
    return false;
  }
  std::string parts[3];
  size_t part_idx = 0;
  for (size_t i = 2; i < key.size(); ++i) {
    char c = key[i];
    if (c == '\\' && i + 1 < key.size()) {
      ++i;
      parts[part_idx] += key[i];
    } else if (c == ':') {
      if (part_idx >= 2) {
        return false;
      }
      ++part_idx;
    } else {
      parts[part_idx] += c;
    }
  }
  if (part_idx != 2) {
    return false;
  }
  src_out = std::move(parts[0]);
  dst_out = std::move(parts[1]);
  label_out = std::move(parts[2]);
  return true;
}

std::string GraphStore::NodeKey(const std::string &node_id) {
  return "n:" + EscapeId(node_id);
}

std::string GraphStore::EdgeKey(const std::string &src,
                                const std::string &dst,
                                const std::string &label) {
  // 格式：e:{src}:{dst}:{label}
  // 三段都需要转义，确保每个 ':' 分隔符都是真正的分隔符
  return "e:" + EscapeId(src) + ":" + EscapeId(dst) + ":" + EscapeId(label);
}

std::string GraphStore::AdjOutKey(const std::string &node_id) {
  return "adj:out:" + EscapeId(node_id);
}

std::string GraphStore::AdjInKey(const std::string &node_id) {
  return "adj:in:" + EscapeId(node_id);
}

std::string GraphStore::VecKey(const std::string &node_id) {
  return "vec:" + EscapeId(node_id);
}

std::string GraphStore::EdgeCountKey(const std::string &src, const std::string &dst) {
  // 格式：ec:{src}:{dst}
  // 与 e:{src}:{dst}:{label} 共享相同的 src/dst 转义规则
  return "ec:" + EscapeId(src) + ":" + EscapeId(dst);
}

// 邻接表内部辅助函数
//
// 邻接表存储格式：JSON 数组字符串，例如 ["alice","bob"]
// 每次修改都是"读 -> 改 -> 写"三步（read-modify-write）。

/** 从 KV 读取邻接表；Key 不存在时返回空列表，不报错 */
std::vector<std::string> GraphStore::LoadAdjList(const std::string &kv_key) const {
  auto val = kv_->get(kv_key);
  if (!val)
    return {}; // Key 不存在 -> 空邻接表
  return GraphSerializer::DeserializeAdjList(*val);
}

/** 将邻接表序列化后写回 KV */
void GraphStore::SaveAdjList(const std::string &kv_key,
                             const std::vector<std::string> &list) {
  kv_->put(kv_key, GraphSerializer::SerializeAdjList(list));
}

/**
 * 向邻接表追加一个 id（自动去重）
 *
 * 使用 ShardedCache::update_in_place 实现原子 read-modify-write，
 * 在分片锁内完成"读取 → 反序列化 → 去重追加 → 序列化 → 写入"整个流程，
 * 消除并发写覆盖问题。
 */
void GraphStore::AdjListAdd(const std::string &kv_key, const std::string &id) {
  kv_->update_in_place(kv_key, [&](const std::optional<std::string> &old_val) {
    auto list = GraphSerializer::DeserializeAdjList(old_val);
    if (std::find(list.begin(), list.end(), id) == list.end()) {
      list.push_back(id);
    }
    return GraphSerializer::SerializeAdjList(list);
  });
}

/**
 * 从邻接表移除一个 id
 *
 * 同样使用 update_in_place 保证原子性。
 * 如果移除后列表变空，返回空字符串作为"空列表"标记；
 * 调用方（AdjListRemove 的调用者）在外部通过 kv_->remove() 删除 Key。
 *
 * 注意：这里不直接在回调内调用 kv_->remove()，因为 remove 会持另一把锁，
 * 在分片锁内调用 remove 会导致死锁。改为返回空序列化结果，
 * 由调用方在 update_in_place 返回后判断是否需要 remove。
 */
void GraphStore::AdjListRemove(const std::string &kv_key, const std::string &id) {
  bool became_empty = false;
  kv_->update_in_place(kv_key, [&](const std::optional<std::string> &old_val) {
    auto list = GraphSerializer::DeserializeAdjList(old_val);
    auto it = std::find(list.begin(), list.end(), id);
    if (it == list.end()) {
      // id 不在列表里，返回原值（不做任何修改）
      became_empty = false;
      return old_val.value_or("");
    }
    list.erase(it);
    became_empty = list.empty();
    return GraphSerializer::SerializeAdjList(list);
  });

  // 在 update_in_place 返回后（分片锁已释放），如果列表变空则删除 Key
  // 这是安全的，因为 update_in_place 已经原子地移除了 id，
  // 后续的 remove 只是清理空 Key，不会导致数据不一致
  if (became_empty) {
    kv_->remove(kv_key);
  }
}

// 边计数器辅助函数
//
// 边计数器 Key 格式：ec:{src}:{dst}
// Value 是 uint64_t 的十进制字符串。
//
// 使用 update_in_place 保证原子性，与 AdjListAdd/AdjListRemove 一致。

/**
 * 原子递增边计数器
 *
 * 在 AddEdge 和 RebuildAdjacencyList 中调用。
 * 使用 update_in_place 在分片锁内完成"读 → 增 1 → 写"的 RMW 周期，
 * 消除并发写覆盖问题。
 */
void GraphStore::IncrementEdgeCount(const std::string &src, const std::string &dst) {
  kv_->update_in_place(EdgeCountKey(src, dst),
                       [&](const std::optional<std::string> &old_val) {
                         uint64_t count = old_val ? std::stoull(*old_val) : 0;
                         return std::to_string(count + 1);
                       });
}

/**
 * 原子递减边计数器，返回递减后的值
 *
 * 在 DeleteEdge 中调用。
 * 返回 0 表示 (src, dst) 间已无其他边，调用方应清理邻接表。
 *
 * 注意：update_in_place 的回调在分片锁内执行，
 * 返回值的捕获通过引用完成，保证线程安全。
 */
uint64_t GraphStore::DecrementEdgeCount(const std::string &src, const std::string &dst) {
  uint64_t new_count = 0;
  kv_->update_in_place(EdgeCountKey(src, dst),
                       [&](const std::optional<std::string> &old_val) {
                         uint64_t count = old_val ? std::stoull(*old_val) : 0;
                         new_count = (count > 0) ? (count - 1) : 0;
                         return std::to_string(new_count);
                       });
  return new_count;
}

/** 添加节点：序列化后写入 n:{node_id} */
void GraphStore::AddNode(const Node &node) {
  std::unique_lock<std::shared_mutex> lock(context_->mutex_);
  const std::string key = NodeKey(node.node_id);
  const bool existed = kv_->get(key).has_value();
  if (!existed && context_->max_nodes_ > 0 &&
      context_->node_count_ + 1 > context_->max_nodes_) {
    throw std::runtime_error("GraphStore: node quota exceeded");
  }
  kv_->put(key, GraphSerializer::SerializeNode(node));
  if (!existed) {
    ++context_->node_count_;
  }
}

/** 查询节点：读取 n:{node_id} 后反序列化；不存在返回 nullopt */
std::optional<Node> GraphStore::GetNode(const std::string &node_id) const {
  std::shared_lock<std::shared_mutex> lock(context_->mutex_);
  auto val = kv_->get(NodeKey(node_id));
  if (!val)
    return std::nullopt;
  return GraphSerializer::DeserializeNode(*val);
}

/**
 * 更新节点属性
 * 只覆盖 n: Key，不碰 adj:out/adj:in（邻接表）和 vec:（embedding）。
 * 这样更新属性不会破坏图的拓扑结构。
 */
void GraphStore::UpdateNode(const Node &node) {
  std::unique_lock<std::shared_mutex> lock(context_->mutex_);
  const std::string key = NodeKey(node.node_id);
  const bool existed = kv_->get(key).has_value();
  if (!existed && context_->max_nodes_ > 0 &&
      context_->node_count_ + 1 > context_->max_nodes_) {
    throw std::runtime_error("GraphStore: node quota exceeded");
  }
  kv_->put(key, GraphSerializer::SerializeNode(node));
  if (!existed) {
    ++context_->node_count_;
  }
}

/**
 * 删除节点（级联删除）
 *
 * 在图写锁内同时处理节点数据、embedding、出边/入边/自环/多标签、邻接表及边计数器。
 */
void GraphStore::DeleteNode(const std::string &node_id) {
  std::unique_lock<std::shared_mutex> lock(context_->mutex_);
  bool mutated = false;
  try {
    if (kv_->remove(NodeKey(node_id))) {
      mutated = true;
      if (context_->node_count_ > 0) {
        --context_->node_count_;
      }
    }
    if (kv_->remove(VecKey(node_id))) {
      mutated = true;
    }

    // 从所有出边邻居的入边邻接表中移除本节点，并清理对应边计数器
    auto out_neighbors = LoadAdjList(AdjOutKey(node_id));
    for (const auto &nb : out_neighbors) {
      mutated = true;
      if (nb != node_id) {
        AdjListRemove(AdjInKey(nb), node_id);
      }
      kv_->remove(EdgeCountKey(node_id, nb));
    }

    // 从所有入边前驱的出边邻接表中移除本节点，并清理对应边计数器
    auto in_predecessors = LoadAdjList(AdjInKey(node_id));
    for (const auto &pred : in_predecessors) {
      mutated = true;
      if (pred != node_id) {
        AdjListRemove(AdjOutKey(pred), node_id);
      }
      kv_->remove(EdgeCountKey(pred, node_id));
    }

    // 删除本节点自己的邻接表与自环计数器
    kv_->remove(AdjOutKey(node_id));
    kv_->remove(AdjInKey(node_id));
    kv_->remove(EdgeCountKey(node_id, node_id));

    // 删除以本节点为端点的所有边数据（e: Key），正确处理含 ':' / '\\' 的转义 ID
    auto all_data = kv_->export_all_data();
    for (const auto &[k, v] : all_data) {
      if (k.size() < 2 || k[0] != 'e' || k[1] != ':') {
        continue;
      }
      std::string src;
      std::string dst;
      std::string label;
      bool parsed = ParseEdgeKey(k, src, dst, label);
      if (!parsed) {
        try {
          Edge e = GraphSerializer::DeserializeEdge(v);
          src = std::move(e.src_id);
          dst = std::move(e.dst_id);
          parsed = true;
        } catch (const std::exception &) {
          continue;
        }
      }
      if (src == node_id || dst == node_id) {
        mutated = true;
        if (kv_->remove(k)) {
          if (context_->edge_count_ > 0) {
            --context_->edge_count_;
          }
        }
        kv_->remove(EdgeCountKey(src, dst));
        if (dst != node_id) {
          AdjListRemove(AdjInKey(dst), node_id);
        }
        if (src != node_id) {
          AdjListRemove(AdjOutKey(src), node_id);
        }
      }
    }
  } catch (...) {
    if (mutated) {
      context_->needs_repair_ = true;
    }
    throw;
  }
}

/**
 * 添加有向边
 *
 * 在图写锁内：
 *   - (src, dst, label) 已存在时仅覆盖边属性，不递增计数或重复改邻接表。
 *   - 新边在首次 KV 写入前按净增量检查配额；超限直接拒绝。
 *   - 写入边记录后若派生态更新失败，标记 needs_repair_ 阻止不完整遍历。
 */
void GraphStore::AddEdge(const Edge &edge) {
  std::unique_lock<std::shared_mutex> lock(context_->mutex_);
  const std::string ekey = EdgeKey(edge.src_id, edge.dst_id, edge.label);
  const bool existed = kv_->get(ekey).has_value();

  if (!existed && context_->max_edges_ > 0 &&
      context_->edge_count_ + 1 > context_->max_edges_) {
    throw std::runtime_error("GraphStore: edge quota exceeded");
  }

  kv_->put(ekey, GraphSerializer::SerializeEdge(edge));
  if (existed) {
    return;
  }

  try {
    maybeFailAddEdgeForTest(AddEdgeFailStage::kAfterEdgePut);

    const std::string ec_key = EdgeCountKey(edge.src_id, edge.dst_id);
    auto ec_val = kv_->get(ec_key);
    const uint64_t prev_count = ec_val ? std::stoull(*ec_val) : 0;
    if (prev_count == 0) {
      AdjListAdd(AdjOutKey(edge.src_id), edge.dst_id);
      maybeFailAddEdgeForTest(AddEdgeFailStage::kMidAdjacencyUpdate);
      AdjListAdd(AdjInKey(edge.dst_id), edge.src_id);
    } else {
      maybeFailAddEdgeForTest(AddEdgeFailStage::kMidAdjacencyUpdate);
    }

    maybeFailAddEdgeForTest(AddEdgeFailStage::kBeforeEdgeCountUpdate);
    kv_->put(ec_key, std::to_string(prev_count + 1));
    ++context_->edge_count_;
  } catch (...) {
    context_->needs_repair_ = true;
    throw;
  }
}

/** 查询边：按三元组 Key 查找；不存在返回 nullopt */
std::optional<Edge> GraphStore::GetEdge(const std::string &src_id,
                                        const std::string &dst_id,
                                        const std::string &label) const {
  std::shared_lock<std::shared_mutex> lock(context_->mutex_);
  auto val = kv_->get(EdgeKey(src_id, dst_id, label));
  if (!val)
    return std::nullopt;
  return GraphSerializer::DeserializeEdge(*val);
}

/**
 * 删除边
 *
 * 在图写锁内：
 *   - 边不存在时直接返回，不修改计数或邻接表。
 *   - 计数从 1 降到 0 时在同一写锁内清理双向邻接表（含空表删除）与计数器。
 */
void GraphStore::DeleteEdge(const std::string &src_id,
                            const std::string &dst_id,
                            const std::string &label) {
  std::unique_lock<std::shared_mutex> lock(context_->mutex_);
  const std::string ekey = EdgeKey(src_id, dst_id, label);
  if (!kv_->remove(ekey)) {
    return;
  }

  try {
    if (context_->edge_count_ > 0) {
      --context_->edge_count_;
    }

    const std::string ec_key = EdgeCountKey(src_id, dst_id);
    auto ec_val = kv_->get(ec_key);
    const uint64_t prev_count = ec_val ? std::stoull(*ec_val) : 0;
    const uint64_t next_count = (prev_count > 0) ? (prev_count - 1) : 0;

    if (next_count == 0) {
      AdjListRemove(AdjOutKey(src_id), dst_id);
      AdjListRemove(AdjInKey(dst_id), src_id);
      kv_->remove(ec_key);
    } else {
      kv_->put(ec_key, std::to_string(next_count));
    }
  } catch (...) {
    context_->needs_repair_ = true;
    throw;
  }
}

// 邻接表查询（公开接口）

/** 返回 node_id 的所有出边邻居；节点无出边时返回空列表 */
std::vector<std::string> GraphStore::GetOutNeighbors(const std::string &node_id) const {
  std::shared_lock<std::shared_mutex> lock(context_->mutex_);
  ensureNotNeedsRepairLocked();
  return LoadAdjList(AdjOutKey(node_id));
}

/** 返回 node_id 的所有入边前驱；节点无入边时返回空列表 */
std::vector<std::string> GraphStore::GetInNeighbors(const std::string &node_id) const {
  std::shared_lock<std::shared_mutex> lock(context_->mutex_);
  ensureNotNeedsRepairLocked();
  return LoadAdjList(AdjInKey(node_id));
}

void GraphStore::RebuildAdjacencyList() {
  std::unique_lock<std::shared_mutex> lock(context_->mutex_);
  auto all_data = kv_->export_all_data();

  std::vector<std::string> keys_to_remove;
  std::vector<std::pair<std::string, std::string>> edge_entries;
  size_t node_count = 0;
  for (const auto &[k, v] : all_data) {
    if (k.size() > 4 && k.substr(0, 4) == "adj:") {
      keys_to_remove.push_back(k);
    } else if (k.size() > 3 && k.substr(0, 3) == "ec:") {
      keys_to_remove.push_back(k);
    } else if (k.size() >= 2 && k[0] == 'n' && k[1] == ':') {
      ++node_count;
    } else if (k.size() > 2 && k[0] == 'e' && k[1] == ':') {
      edge_entries.push_back({k, v});
    }
  }

  all_data.clear();

  for (const auto &k : keys_to_remove) {
    kv_->remove(k);
  }

  size_t edge_count = 0;
  for (const auto &[k, v] : edge_entries) {
    (void)k;
    try {
      Edge edge = GraphSerializer::DeserializeEdge(v);
      AdjListAdd(AdjOutKey(edge.src_id), edge.dst_id);
      AdjListAdd(AdjInKey(edge.dst_id), edge.src_id);
      IncrementEdgeCount(edge.src_id, edge.dst_id);
      ++edge_count;
    } catch (const std::exception &) {
      // 跳过损坏的边数据，继续处理其他边
    }
  }

  context_->node_count_ = node_count;
  context_->edge_count_ = edge_count;
  context_->needs_repair_ = false;
}

// K-hop BFS 遍历
// 算法：标准 BFS，用 visited 集合防止重复访问和死循环（处理有环图）。
// 返回 {node_id -> hop_distance}，不含起始节点。

std::unordered_map<std::string, int> GraphStore::KHopNeighbors(
    const std::string &start_id, int k) const {
  {
    std::shared_lock<std::shared_mutex> lock(context_->mutex_);
    ensureNotNeedsRepairLocked();
  }
  std::unordered_map<std::string, int> result;
  if (k <= 0)
    return result; // k=0 直接返回空

  std::unordered_set<std::string> visited;
  // queue 存 {节点ID, 当前跳数}
  std::queue<std::pair<std::string, int>> q;

  visited.insert(start_id);
  q.push({start_id, 0});

  while (!q.empty()) {
    auto [node, depth] = q.front();
    q.pop();

    if (depth >= k)
      continue; // 已达到最大跳数，不再扩展

    for (const auto &nb : GetOutNeighbors(node)) {
      // visited.insert 返回 {iterator, bool}，bool=true 表示是新节点
      if (visited.insert(nb).second) {
        result[nb] = depth + 1;
        q.push({nb, depth + 1});
      }
    }
  }
  return result;
}

// 最短路径查询（BFS）
// 用 parent map 记录每个节点的前驱，找到终点后回溯还原路径。

std::vector<std::string> GraphStore::FindPath(const std::string &src_id,
                                              const std::string &dst_id,
                                              int max_hops) const {
  {
    std::shared_lock<std::shared_mutex> lock(context_->mutex_);
    ensureNotNeedsRepairLocked();
  }
  // 特殊情况：起点等于终点
  if (src_id == dst_id)
    return {src_id};

  // parent[node] = 到达 node 的前驱节点，用于路径回溯
  std::unordered_map<std::string, std::string> parent;
  std::queue<std::string> q;
  std::unordered_set<std::string> visited;

  visited.insert(src_id);
  q.push(src_id);
  int hops = 0;

  while (!q.empty() && hops < max_hops) {
    // 按层处理，每层代表一跳
    int level_size = static_cast<int>(q.size());
    ++hops;

    for (int i = 0; i < level_size; ++i) {
      std::string cur = q.front();
      q.pop();

      for (const auto &nb : GetOutNeighbors(cur)) {
        if (visited.insert(nb).second) {
          parent[nb] = cur; // 记录前驱

          if (nb == dst_id) {
            // 找到终点，从 parent map 回溯路径
            std::vector<std::string> path;
            for (std::string n = dst_id; n != src_id; n = parent[n]) {
              path.push_back(n);
            }
            path.push_back(src_id);
            // 回溯得到的是逆序，翻转后得到正向路径
            std::reverse(path.begin(), path.end());
            return path;
          }
          q.push(nb);
        }
      }
    }
  }
  return {}; // 无路径或超出 max_hops
}

// Embedding 存取
// 格式：float[] 的 raw bytes，直接用 memcpy 转换，与 VectorOps 兼容。

/**
 * 存储 embedding：把 float[] 的内存字节直接写入 KV
 * 例：{1.0f, 2.0f} -> 8 字节的字符串（每个 float 4 字节）
 */
void GraphStore::SetNodeEmbedding(const std::string &node_id,
                                  const std::vector<float> &embedding) {
  std::unique_lock<std::shared_mutex> lock(context_->mutex_);
  std::string raw(reinterpret_cast<const char *>(embedding.data()),
                  embedding.size() * sizeof(float));
  kv_->put(VecKey(node_id), raw);
}

/**
 * 读取 embedding：把 KV 中的字节流还原为 float[]
 * 维度 = 字节数 / 4（每个 float 4 字节）
 */
std::vector<float> GraphStore::GetNodeEmbedding(const std::string &node_id) const {
  std::shared_lock<std::shared_mutex> lock(context_->mutex_);
  auto val = kv_->get(VecKey(node_id));
  if (!val || val->empty())
    return {};
  size_t dim = val->size() / sizeof(float);
  std::vector<float> vec(dim);
  std::memcpy(vec.data(), val->data(), dim * sizeof(float));
  return vec;
}

/**
 * 向量相似度检索
 *
 * 遍历所有 vec: 前缀的 Key，对每个 embedding 调用 CosineSimilarity_AVX2。
 * 用最小堆维护 top-k：堆顶是当前 top-k 中相似度最低的，
 * 新元素比堆顶大时才入堆，保证堆始终是最高的 k 个。
 * 最后将堆内容倒序输出（降序）。
 *
 * 维度不匹配的节点直接跳过，不中断查询。
 */
bool GraphStore::EnableVectorIndex(const GraphKVStore::AnnConfig &config) {
  GraphKVStore::AnnConfig graph_cfg = config;
  graph_cfg.key_prefix = kVecPrefix;
  graph_cfg.metric = minkv::vector::AnnMetric::COSINE;
  return kv_->enable_named_ann_index(kGraphVecIndexName, graph_cfg);
}

bool GraphStore::EnableVectorIndex(size_t dim,
                                   size_t M,
                                   size_t M0,
                                   size_t ef_construction,
                                   size_t ef_search,
                                   double compact_ratio) {
  GraphKVStore::AnnConfig graph_cfg;
  graph_cfg.dim = dim;
  graph_cfg.M = M;
  graph_cfg.M0 = M0;
  graph_cfg.ef_construction = ef_construction;
  graph_cfg.ef_search = ef_search;
  graph_cfg.compact_ratio = compact_ratio;
  return EnableVectorIndex(graph_cfg);
}

void GraphStore::DisableVectorIndex() {
  kv_->disable_named_ann_index(kGraphVecIndexName);
}

bool GraphStore::IsVectorIndexEnabled() const {
  return kv_->named_ann_enabled(kGraphVecIndexName);
}

std::optional<std::vector<std::pair<std::string, float>>>
GraphStore::SearchSimilarNodesAnnLocked(const std::vector<float> &query_embedding,
                                        int top_k) const {
  if (query_embedding.empty() || top_k <= 0) {
    return std::nullopt;
  }
  const auto indexed = kv_->search_named_ann_index(
      kGraphVecIndexName, query_embedding, static_cast<size_t>(top_k));
  if (!indexed.has_value()) {
    return std::nullopt;
  }

  std::vector<std::pair<std::string, float>> results;
  results.reserve(indexed->size());
  const size_t prefix_len = std::strlen(kVecPrefix);
  for (const auto &hit : *indexed) {
    if (hit.first.size() <= prefix_len || hit.first.rfind(kVecPrefix, 0) != 0) {
      continue;
    }
    const std::string escaped = hit.first.substr(prefix_len);
    std::string node_id;
    node_id.reserve(escaped.size());
    for (size_t i = 0; i < escaped.size(); ++i) {
      if (escaped[i] == '\\' && i + 1 < escaped.size()) {
        ++i;
        node_id += escaped[i];
      } else {
        node_id += escaped[i];
      }
    }
    results.emplace_back(std::move(node_id), 1.0f - hit.second);
  }
  return results;
}

std::optional<std::vector<std::pair<std::string, float>>>
GraphStore::SearchSimilarNodesAnn(const std::vector<float> &query_embedding,
                                  int top_k) const {
  std::shared_lock<std::shared_mutex> lock(context_->mutex_);
  return SearchSimilarNodesAnnLocked(query_embedding, top_k);
}

std::vector<std::pair<std::string, float>> GraphStore::SearchSimilarNodes(
    const std::vector<float> &query_embedding, int top_k) const {
  std::shared_lock<std::shared_mutex> lock(context_->mutex_);
  if (query_embedding.empty() || top_k <= 0) {
    return {};
  }

  if (auto indexed = SearchSimilarNodesAnnLocked(query_embedding, top_k)) {
    return *indexed;
  }

  return SearchSimilarNodesExact(query_embedding, top_k);
}

std::vector<std::pair<std::string, float>> GraphStore::SearchSimilarNodesExact(
    const std::vector<float> &query_embedding, int top_k) const {
  if (query_embedding.empty() || top_k <= 0)
    return {};

  const size_t query_dim = query_embedding.size();
  const size_t expected_bytes = query_dim * sizeof(float);
  const float *query_ptr = query_embedding.data();
  const size_t prefix_len = std::strlen(kVecPrefix);

  // 最小堆：{similarity, node_id}，堆顶是相似度最小的元素
  using Entry = std::pair<float, std::string>;
  std::priority_queue<Entry, std::vector<Entry>, std::greater<Entry>> min_heap;

  // 逐分片提取匹配 vec: 前缀且字节长度一致的候选，在分片锁外执行 AVX2 余弦评分。
  auto predicate = [&](const std::string &k, const std::string &v) -> bool {
    return k.size() > prefix_len && k.rfind(kVecPrefix, 0) == 0 &&
           v.size() == expected_bytes;
  };

  kv_->for_each_shard_matching(
      predicate, [&](const std::vector<std::pair<std::string, std::string>> &batch) {
        for (const auto &[k, v] : batch) {
          const float *node_ptr = reinterpret_cast<const float *>(v.data());
          const float sim =
              VectorOps::CosineSimilarity_AVX2(query_ptr, node_ptr, query_dim);

          const std::string escaped_id = k.substr(prefix_len);
          std::string node_id;
          node_id.reserve(escaped_id.size());
          for (size_t i = 0; i < escaped_id.size(); ++i) {
            if (escaped_id[i] == '\\' && i + 1 < escaped_id.size()) {
              ++i;
              node_id += escaped_id[i];
            } else {
              node_id += escaped_id[i];
            }
          }

          if (static_cast<int>(min_heap.size()) < top_k) {
            min_heap.push({sim, std::move(node_id)});
          } else if (sim > min_heap.top().first) {
            min_heap.pop();
            min_heap.push({sim, std::move(node_id)});
          }
        }
      });

  // 将堆内容转为降序结果
  std::vector<std::pair<std::string, float>> result;
  result.reserve(min_heap.size());
  while (!min_heap.empty()) {
    auto [s, id] = min_heap.top();
    min_heap.pop();
    result.push_back({std::move(id), s});
  }
  std::reverse(result.begin(), result.end());
  return result;
}

/**
 * GraphRAG 两阶段查询
 *
 * SearchSimilarNodes 找到 vector_top_k 个入口节点
 * 对每个入口节点做 KHopNeighbors(hop_depth) 扩展上下文（满足条件时通过线程池并发）
 * 入口节点按向量相似度降序排在前面，扩展节点按最短 hop 距离、node_id 排序，
 * 最后加载完整节点属性并跳过不存在的节点。
 */
std::vector<Node> GraphStore::GraphRAGQuery(const std::vector<float> &query_embedding,
                                            int vector_top_k,
                                            int hop_depth) const {
  {
    std::shared_lock<std::shared_mutex> lock(context_->mutex_);
    ensureNotNeedsRepairLocked();
  }
  // 向量检索入口节点
  auto entries = SearchSimilarNodes(query_embedding, vector_top_k);
  if (entries.empty())
    return {};

  std::vector<std::string> entry_ids;
  entry_ids.reserve(entries.size());
  std::unordered_set<std::string> entry_id_set;
  for (const auto &[entry_id, score] : entries) {
    if (entry_id_set.insert(entry_id).second) {
      entry_ids.push_back(entry_id);
    }
  }

  // 并发 K-hop 扩展
  // 策略：有线程池 且 入口节点 > 1 且 hop_depth >= 2 时并发，否则串行
  // 线程池预创建线程，消除 std::async 每次创建线程的 50~200μs 开销
  const bool use_parallel =
      thread_pool_ && (static_cast<int>(entry_ids.size()) > 1) && (hop_depth >= 2);
  std::unordered_map<std::string, int> expansion_depths;

  if (use_parallel) {
    // 并发路径：通过线程池提交 BFS 任务
    // BFS 是纯读操作，ShardedCache 的 shared_lock 支持并发读，无锁竞争
    std::vector<std::future<std::unordered_map<std::string, int>>> futures;
    futures.reserve(entry_ids.size());
    for (const auto &entry_id : entry_ids) {
      futures.push_back(thread_pool_->submit([this, entry_id, hop_depth]() {
        invokeWorkerHookForTest();
        return KHopNeighbors(entry_id, hop_depth);
      }));
    }
    for (auto &fut : futures) {
      for (const auto &[nb_id, dist] : fut.get()) {
        if (entry_id_set.count(nb_id) == 0) {
          auto [it, inserted] = expansion_depths.emplace(nb_id, dist);
          if (!inserted && dist < it->second) {
            it->second = dist;
          }
        }
      }
    }
  } else {
    // 串行路径：单入口、浅 hop 或无线程池时使用
    for (const auto &entry_id : entry_ids) {
      for (const auto &[nb_id, dist] : KHopNeighbors(entry_id, hop_depth)) {
        if (entry_id_set.count(nb_id) == 0) {
          auto [it, inserted] = expansion_depths.emplace(nb_id, dist);
          if (!inserted && dist < it->second) {
            it->second = dist;
          }
        }
      }
    }
  }

  std::vector<std::string> ordered_ids = std::move(entry_ids);
  std::vector<std::pair<int, std::string>> expansion_ids;
  expansion_ids.reserve(expansion_depths.size());
  for (const auto &[node_id, depth] : expansion_depths) {
    expansion_ids.emplace_back(depth, node_id);
  }
  std::sort(expansion_ids.begin(), expansion_ids.end());
  ordered_ids.reserve(ordered_ids.size() + expansion_ids.size());
  for (const auto &[depth, node_id] : expansion_ids) {
    ordered_ids.push_back(node_id);
  }

  // 加载完整节点属性，保持入口优先和扩展结果的稳定顺序
  std::vector<Node> result;
  result.reserve(ordered_ids.size());
  for (const auto &node_id : ordered_ids) {
    auto node = GetNode(node_id);
    if (node) {
      result.push_back(std::move(*node));
    }
  }
  return result;
}

} // namespace graph

namespace graph {

/**
 * GraphRAG 两阶段查询 (批量并发版)
 *
 * 核心流程:
 *  1. 并发向量检索: 对每个 query_embedding 并发调用 SearchSimilarNodes
 *  2. 结果合并: 按 query 输入顺序合并并去重入口节点
 *  3. 并发图遍历: 对所有入口节点并发执行 KHopNeighbors
 */
std::vector<Node> GraphStore::GraphRAGQuery(
    const std::vector<std::vector<float>> &query_embeddings,
    int vector_top_k,
    int hop_depth) const {
  {
    std::shared_lock<std::shared_mutex> lock(context_->mutex_);
    ensureNotNeedsRepairLocked();
  }
  if (query_embeddings.empty()) {
    return {};
  }

  // 并发向量检索入口节点
  std::vector<std::string> all_entry_node_ids;
  std::unordered_set<std::string> seen_entry_node_ids;
  const bool use_parallel_search = thread_pool_ && (query_embeddings.size() > 1);

  if (use_parallel_search) {
    std::vector<std::future<std::vector<std::pair<std::string, float>>>> search_futures;
    search_futures.reserve(query_embeddings.size());

    for (const auto &embedding : query_embeddings) {
      search_futures.push_back(thread_pool_->submit([this, embedding, vector_top_k]() {
        invokeWorkerHookForTest();
        return SearchSimilarNodes(embedding, vector_top_k);
      }));
    }

    for (auto &fut : search_futures) {
      for (const auto &[node_id, score] : fut.get()) {
        if (seen_entry_node_ids.insert(node_id).second) {
          all_entry_node_ids.push_back(node_id);
        }
      }
    }
  } else {
    // 串行路径
    for (const auto &embedding : query_embeddings) {
      auto entries = SearchSimilarNodes(embedding, vector_top_k);
      for (const auto &[node_id, score] : entries) {
        if (seen_entry_node_ids.insert(node_id).second) {
          all_entry_node_ids.push_back(node_id);
        }
      }
    }
  }

  if (all_entry_node_ids.empty()) {
    return {};
  }

  // 并发 K-hop 扩展
  const bool use_parallel_bfs =
      thread_pool_ && (all_entry_node_ids.size() > 1) && (hop_depth >= 1);
  std::unordered_map<std::string, int> expansion_depths;

  if (use_parallel_bfs) {
    std::vector<std::future<std::unordered_map<std::string, int>>> bfs_futures;
    bfs_futures.reserve(all_entry_node_ids.size());
    for (const auto &entry_id : all_entry_node_ids) {
      bfs_futures.push_back(thread_pool_->submit([this, entry_id, hop_depth]() {
        invokeWorkerHookForTest();
        return KHopNeighbors(entry_id, hop_depth);
      }));
    }

    for (auto &fut : bfs_futures) {
      for (const auto &[nb_id, dist] : fut.get()) {
        if (seen_entry_node_ids.count(nb_id) == 0) {
          auto [it, inserted] = expansion_depths.emplace(nb_id, dist);
          if (!inserted && dist < it->second) {
            it->second = dist;
          }
        }
      }
    }
  } else {
    // 串行路径
    if (hop_depth >= 1) {
      for (const auto &entry_id : all_entry_node_ids) {
        for (const auto &[nb_id, dist] : KHopNeighbors(entry_id, hop_depth)) {
          if (seen_entry_node_ids.count(nb_id) == 0) {
            auto [it, inserted] = expansion_depths.emplace(nb_id, dist);
            if (!inserted && dist < it->second) {
              it->second = dist;
            }
          }
        }
      }
    }
  }

  std::vector<std::string> ordered_ids = std::move(all_entry_node_ids);
  std::vector<std::pair<int, std::string>> expansion_ids;
  expansion_ids.reserve(expansion_depths.size());
  for (const auto &[node_id, depth] : expansion_depths) {
    expansion_ids.emplace_back(depth, node_id);
  }
  std::sort(expansion_ids.begin(), expansion_ids.end());
  ordered_ids.reserve(ordered_ids.size() + expansion_ids.size());
  for (const auto &[depth, node_id] : expansion_ids) {
    ordered_ids.push_back(node_id);
  }

  // 加载完整节点属性，保持入口优先和扩展结果的稳定顺序
  std::vector<Node> result;
  result.reserve(ordered_ids.size());
  for (const auto &node_id : ordered_ids) {
    auto node = GetNode(node_id);
    if (node) {
      result.push_back(std::move(*node));
    }
  }
  return result;
}
} // namespace graph
} // namespace minkv
