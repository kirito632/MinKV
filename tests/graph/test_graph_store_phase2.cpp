/**
 * Phase 2 测试：邻接表一致性 Property-Based Tests
 *
 * Property 7：邻接表一致性不变量
 *   任意边 (src,dst,label) 存在时：
 *     dst ∈ GetOutNeighbors(src)
 *     src ∈ GetInNeighbors(dst)
 *   DeleteEdge 后若 (src,dst) 间无其他边：
 *     dst ∉ GetOutNeighbors(src)
 *     src ∉ GetInNeighbors(dst)
 *   Validates: Requirements 4.1, 4.2, 4.3
 *
 * Property 8：DeleteNode 完整性
 *   DeleteNode 后 GetNode / GetNodeEmbedding /
 *   GetOutNeighbors / GetInNeighbors 均返回空/nullopt
 *   Validates: Requirements 2.5, 7.4
 *
 * 单元测试（边界情况）：
 *   - 多 label 边去重：(src,dst) 有两条不同 label 的边时，邻接表只记录一条 dst
 *   - 最后一条边删除后邻接表条目消失
 *   - DeleteNode 级联清理邻居的邻接表
 *   - 无出/入边节点返回空列表
 */

#include <rapidcheck.h>

#include <algorithm>
#include <atomic>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

#include "core/sharded_cache.h"
#include "graph/graph_store.h"
#include "graph/graph_types.h"

using namespace minkv::graph;
using GraphKVStore = minkv::db::ShardedCache<std::string, std::string>;

// ── 辅助
// ──────────────────────────────────────────────────────────────────────

#define CHECK(cond, msg)                     \
  do {                                       \
    if (!(cond)) {                           \
      std::cerr << "[FAIL] " << msg << "\n"; \
      return false;                          \
    }                                        \
  } while (0)

#define PASS(name)                          \
  do {                                      \
    std::cout << "[PASS] " << name << "\n"; \
  } while (0)

static std::shared_ptr<GraphKVStore> make_kv() {
  return std::make_shared<GraphKVStore>(1024, 4);
}

static bool contains(const std::vector<std::string> &v, const std::string &s) {
  return std::find(v.begin(), v.end(), s) != v.end();
}

// ── 单元测试
// ──────────────────────────────────────────────────────────────────

// AddEdge 后邻接表包含对应条目
bool test_adj_add_edge_updates_adj() {
  auto kv = make_kv();
  GraphStore gs(kv);

  gs.AddEdge({"alice", "bob", "KNOWS", 1.0f, ""});

  CHECK(contains(gs.GetOutNeighbors("alice"), "bob"),
        "AddEdge: bob in alice's out-neighbors");
  CHECK(contains(gs.GetInNeighbors("bob"), "alice"),
        "AddEdge: alice in bob's in-neighbors");
  PASS("AddEdge updates adjacency lists");
  return true;
}

// DeleteEdge 后邻接表条目消失（单条边）
bool test_adj_delete_edge_removes_adj() {
  auto kv = make_kv();
  GraphStore gs(kv);

  gs.AddEdge({"alice", "bob", "KNOWS", 1.0f, ""});
  gs.DeleteEdge("alice", "bob", "KNOWS");

  CHECK(!contains(gs.GetOutNeighbors("alice"), "bob"),
        "DeleteEdge: bob removed from alice's out-neighbors");
  CHECK(!contains(gs.GetInNeighbors("bob"), "alice"),
        "DeleteEdge: alice removed from bob's in-neighbors");
  PASS("DeleteEdge removes adjacency entries");
  return true;
}

// 多 label 边：邻接表去重，只有最后一条边删除后才移除条目
bool test_adj_multi_label_dedup() {
  auto kv = make_kv();
  GraphStore gs(kv);

  gs.AddEdge({"a", "b", "KNOWS", 1.0f, ""});
  gs.AddEdge({"a", "b", "LIKES", 0.5f, ""});

  // 邻接表中 b 只出现一次
  auto out = gs.GetOutNeighbors("a");
  int count = (int)std::count(out.begin(), out.end(), "b");
  CHECK(count == 1, "Multi-label: b appears exactly once in out-neighbors");

  // 删除一条边后，另一条还在，邻接表保留
  gs.DeleteEdge("a", "b", "KNOWS");
  CHECK(contains(gs.GetOutNeighbors("a"), "b"),
        "Multi-label: b still in out-neighbors after deleting one label");

  // 删除最后一条边后，邻接表条目消失
  gs.DeleteEdge("a", "b", "LIKES");
  CHECK(!contains(gs.GetOutNeighbors("a"), "b"),
        "Multi-label: b removed after all labels deleted");
  CHECK(!contains(gs.GetInNeighbors("b"), "a"),
        "Multi-label: a removed from b's in-neighbors after all labels deleted");
  PASS("Multi-label edge deduplication in adjacency list");
  return true;
}

// 无出/入边节点返回空列表
bool test_adj_empty_neighbors() {
  auto kv = make_kv();
  GraphStore gs(kv);

  gs.AddNode({"isolated", "{}"});

  CHECK(gs.GetOutNeighbors("isolated").empty(), "Isolated node: out-neighbors is empty");
  CHECK(gs.GetInNeighbors("isolated").empty(), "Isolated node: in-neighbors is empty");
  PASS("Isolated node returns empty neighbor lists");
  return true;
}

// DeleteNode 级联清理：邻居的邻接表中不再包含被删节点
bool test_delete_node_cascades_adj() {
  auto kv = make_kv();
  GraphStore gs(kv);

  // alice -> bob -> charlie
  gs.AddNode({"alice", "{}"});
  gs.AddNode({"bob", "{}"});
  gs.AddNode({"charlie", "{}"});
  gs.AddEdge({"alice", "bob", "KNOWS", 1.0f, ""});
  gs.AddEdge({"bob", "charlie", "KNOWS", 1.0f, ""});

  gs.DeleteNode("bob");

  // bob 的节点数据消失
  CHECK(!gs.GetNode("bob").has_value(), "DeleteNode: bob's node data gone");
  // alice 的出边邻接表中不再有 bob
  CHECK(!contains(gs.GetOutNeighbors("alice"), "bob"),
        "DeleteNode: bob removed from alice's out-neighbors");
  // charlie 的入边邻接表中不再有 bob
  CHECK(!contains(gs.GetInNeighbors("charlie"), "bob"),
        "DeleteNode: bob removed from charlie's in-neighbors");
  CHECK(!kv->get("adj:out:alice") && !kv->get("adj:in:charlie"),
        "DeleteNode must not recreate empty adjacency keys");
  CHECK(gs.VerifyDerivedState(), "DeleteNode leaves consistent derived state");
  PASS("DeleteNode cascades adjacency cleanup");
  return true;
}

// DeleteNode 同时删除 embedding
bool test_delete_node_removes_embedding() {
  auto kv = make_kv();
  GraphStore gs(kv);

  gs.AddNode({"node1", "{}"});
  gs.SetNodeEmbedding("node1", {1.0f, 2.0f, 3.0f});
  gs.DeleteNode("node1");

  CHECK(gs.GetNodeEmbedding("node1").empty(), "DeleteNode: embedding removed");
  PASS("DeleteNode removes embedding");
  return true;
}

bool test_graphrag_result_ordering() {
  auto kv = make_kv();
  GraphStore gs(kv, 0);
  GraphStore parallel_gs(kv, 4);

  for (const auto &id : {"seed_high",
                         "seed_low",
                         "seed_y",
                         "a",
                         "bridge",
                         "close_to_low",
                         "z",
                         "shared",
                         "mid",
                         "far",
                         "q"}) {
    gs.AddNode({id, "{}"});
  }
  gs.SetNodeEmbedding("seed_high", {1.0f, 0.0f});
  gs.SetNodeEmbedding("seed_low", {0.8f, 0.6f});
  gs.SetNodeEmbedding("seed_y", {0.0f, 1.0f});
  // Cross-seed edges ensure a seed reached from another seed stays in its seed slot.
  gs.AddEdge({"seed_high", "seed_low", "LINK", 1.0f, ""});
  gs.AddEdge({"seed_low", "seed_high", "LINK", 1.0f, ""});
  gs.AddEdge({"seed_high", "z", "LINK", 1.0f, ""});
  gs.AddEdge({"seed_high", "shared", "LINK", 1.0f, ""});
  gs.AddEdge({"seed_high", "bridge", "LINK", 1.0f, ""});
  gs.AddEdge({"bridge", "close_to_low", "LINK", 1.0f, ""});
  gs.AddEdge({"seed_low", "a", "LINK", 1.0f, ""});
  gs.AddEdge({"seed_low", "mid", "LINK", 1.0f, ""});
  gs.AddEdge({"seed_low", "close_to_low", "LINK", 1.0f, ""});
  gs.AddEdge({"mid", "shared", "LINK", 1.0f, ""});
  gs.AddEdge({"mid", "far", "LINK", 1.0f, ""});
  gs.AddEdge({"seed_y", "q", "LINK", 1.0f, ""});

  auto ids = [](const std::vector<Node> &nodes) {
    std::vector<std::string> result;
    result.reserve(nodes.size());
    for (const auto &node : nodes) {
      result.push_back(node.node_id);
    }
    return result;
  };

  // Single-query: serial & parallel must match, shortest hop overrides deeper paths.
  const std::vector<std::string> expected_single = {
      "seed_high", "seed_low", "a", "bridge", "close_to_low", "mid", "shared", "z", "far"};
  CHECK(ids(gs.GraphRAGQuery({1.0f, 0.0f}, 2, 2)) == expected_single,
        "Single-query serial keeps vector seeds first and sorts expansions by hop/id");
  CHECK(ids(gs.GraphRAGQuery({1.0f, 0.0f}, 2, 2)) == expected_single,
        "Single-query serial result order is repeatable");
  for (int i = 0; i < 5; ++i) {
    CHECK(ids(parallel_gs.GraphRAGQuery({1.0f, 0.0f}, 2, 2)) == expected_single,
          "Single-query parallel result order matches serial and is repeatable");
  }

  // hop_depth == 0: returns only seeds in similarity order.
  const std::vector<std::string> expected_zero_hop = {"seed_high", "seed_low"};
  CHECK(ids(gs.GraphRAGQuery({1.0f, 0.0f}, 2, 0)) == expected_zero_hop,
        "Single-query serial hop_depth=0 returns only seeds");
  CHECK(ids(parallel_gs.GraphRAGQuery({1.0f, 0.0f}, 2, 0)) == expected_zero_hop,
        "Single-query parallel hop_depth=0 returns only seeds");

  // Batch query (top_k=1): deduplicates repeated query seeds in input order.
  const std::vector<std::vector<float>> queries_k1 = {
      {1.0f, 0.0f}, {1.0f, 0.0f}, {0.0f, 1.0f}};
  const std::vector<std::string> expected_batch_k1 = {"seed_high",
                                                      "seed_y",
                                                      "bridge",
                                                      "q",
                                                      "seed_low",
                                                      "shared",
                                                      "z",
                                                      "a",
                                                      "close_to_low",
                                                      "mid"};
  CHECK(ids(gs.GraphRAGQuery(queries_k1, 1, 2)) == expected_batch_k1,
        "Batch serial (top_k=1) deduplicates seeds in input order and sorts expansions");
  for (int i = 0; i < 5; ++i) {
    CHECK(ids(parallel_gs.GraphRAGQuery(queries_k1, 1, 2)) == expected_batch_k1,
          "Batch parallel (top_k=1) matches serial regardless of thread scheduling");
  }

  // Batch query (top_k=2): overlapping seeds across distinct queries keep first-seen
  // input order (seed_y, seed_low from query 0; seed_high from query 1).
  const std::vector<std::vector<float>> queries_k2 = {
      {0.0f, 1.0f}, {1.0f, 0.0f}, {0.0f, 1.0f}};
  const std::vector<std::string> expected_batch_k2 = {"seed_y",
                                                      "seed_low",
                                                      "seed_high",
                                                      "a",
                                                      "bridge",
                                                      "close_to_low",
                                                      "mid",
                                                      "q",
                                                      "shared",
                                                      "z",
                                                      "far"};
  CHECK(ids(gs.GraphRAGQuery(queries_k2, 2, 2)) == expected_batch_k2,
        "Batch serial (top_k=2) preserves input-order seed dedup and sorted expansions");
  for (int i = 0; i < 5; ++i) {
    CHECK(ids(parallel_gs.GraphRAGQuery(queries_k2, 2, 2)) == expected_batch_k2,
          "Batch parallel (top_k=2) matches serial and is repeatable");
  }

  // Batch hop_depth == 0: returns only deduplicated seeds in input order.
  const std::vector<std::string> expected_batch_zero = {
      "seed_y", "seed_low", "seed_high"};
  CHECK(ids(gs.GraphRAGQuery(queries_k2, 2, 0)) == expected_batch_zero,
        "Batch serial hop_depth=0 returns only deduplicated seeds");
  CHECK(ids(parallel_gs.GraphRAGQuery(queries_k2, 2, 0)) == expected_batch_zero,
        "Batch parallel hop_depth=0 returns only deduplicated seeds");

  PASS("GraphRAG result ordering is stable (serial/parallel, single/batch, hop=0)");
  return true;
}

bool test_graphrag_ordering_missing_nodes_and_ann() {
  auto ids = [](const std::vector<Node> &nodes) {
    std::vector<std::string> result;
    result.reserve(nodes.size());
    for (const auto &node : nodes) {
      result.push_back(node.node_id);
    }
    return result;
  };

  // Part 1: Missing nodes (no n: record) are skipped without breaking order.
  {
    auto kv = make_kv();
    GraphStore gs(kv, 0);
    GraphStore parallel_gs(kv, 2);

    gs.AddNode({"real_seed", "{}"});
    gs.AddNode({"ghost_child", "{}"});
    gs.AddNode({"real_nb", "{}"});
    gs.SetNodeEmbedding("ghost_seed", {1.0f, 0.0f});
    gs.SetNodeEmbedding("real_seed", {0.8f, 0.6f});
    gs.AddEdge({"ghost_seed", "ghost_child", "LINK", 1.0f, ""});
    gs.AddEdge({"real_seed", "ghost_nb", "LINK", 1.0f, ""});
    gs.AddEdge({"real_seed", "real_nb", "LINK", 1.0f, ""});

    const std::vector<std::string> expected = {"real_seed", "ghost_child", "real_nb"};
    CHECK(ids(gs.GraphRAGQuery({1.0f, 0.0f}, 2, 1)) == expected,
          "Single serial skips missing seed/neighbor while preserving order");
    CHECK(ids(parallel_gs.GraphRAGQuery({1.0f, 0.0f}, 2, 2)) == expected,
          "Single parallel skips missing seed/neighbor while preserving order");

    const std::vector<std::vector<float>> batch_q = {{1.0f, 0.0f}, {0.8f, 0.6f}};
    CHECK(ids(gs.GraphRAGQuery(batch_q, 2, 1)) == expected,
          "Batch serial skips missing seed/neighbor while preserving order");
    CHECK(ids(parallel_gs.GraphRAGQuery(batch_q, 2, 1)) == expected,
          "Batch parallel skips missing seed/neighbor while preserving order");

    const std::vector<std::string> expected_zero = {"real_seed"};
    CHECK(ids(gs.GraphRAGQuery({1.0f, 0.0f}, 2, 0)) == expected_zero,
          "hop_depth=0 skips missing seed");
  }

  // Part 2: Cosine-HNSW ANN path owned by GraphStore preserves deterministic ordering.
  {
    auto kv = make_kv();
    GraphStore parallel_gs(kv, 2);
    GraphKVStore::AnnConfig ann_config;
    ann_config.dim = 8;
    ann_config.ef_search = 32;
    CHECK(parallel_gs.EnableVectorIndex(ann_config),
          "Enable graph-owned cosine ANN index for ordering test");

    for (const auto &id :
         {"seed_high", "seed_low", "seed_y", "a", "z", "shared", "far"}) {
      parallel_gs.AddNode({id, "{}"});
    }
    parallel_gs.SetNodeEmbedding("seed_high", {1.0f, 0, 0, 0, 0, 0, 0, 0});
    parallel_gs.SetNodeEmbedding("seed_low", {0.8f, 0.6f, 0, 0, 0, 0, 0, 0});
    parallel_gs.SetNodeEmbedding("seed_y", {0, 1.0f, 0, 0, 0, 0, 0, 0});
    parallel_gs.AddEdge({"seed_high", "seed_low", "LINK", 1.0f, ""});
    parallel_gs.AddEdge({"seed_high", "z", "LINK", 1.0f, ""});
    parallel_gs.AddEdge({"seed_high", "shared", "LINK", 1.0f, ""});
    parallel_gs.AddEdge({"seed_low", "a", "LINK", 1.0f, ""});
    parallel_gs.AddEdge({"a", "far", "LINK", 1.0f, ""});

    const std::vector<float> qx = {1.0f, 0, 0, 0, 0, 0, 0, 0};
    const std::vector<float> qy = {0, 1.0f, 0, 0, 0, 0, 0, 0};
    auto ann_hits = parallel_gs.SearchSimilarNodesAnn(qx, 2);
    CHECK(ann_hits.has_value() && ann_hits->size() == 2,
          "ANN fast path is active for GraphStore vector search");

    const std::vector<std::string> expected_ann_single = {
        "seed_high", "seed_low", "a", "shared", "z", "far"};
    CHECK(ids(parallel_gs.GraphRAGQuery(qx, 2, 2)) == expected_ann_single,
          "ANN single query keeps seeds first and sorts expansions by hop/id");

    const std::vector<std::string> expected_ann_batch = {
        "seed_y", "seed_high", "seed_low", "shared", "z", "a"};
    CHECK(ids(parallel_gs.GraphRAGQuery({qy, qx}, 1, 2)) == expected_ann_batch,
          "ANN batch query keeps input-order seeds first and sorts expansions");
  }

  PASS("GraphRAG result ordering handles missing nodes and ANN path");
  return true;
}

// ── Arbitrary 生成器
// ──────────────────────────────────────────────────────────

namespace rc {

template <>
struct Arbitrary<Node> {
  static Gen<Node> arbitrary() {
    return gen::build<Node>(
        gen::set(&Node::node_id, gen::arbitrary<std::string>()),
        gen::set(&Node::properties_json, gen::arbitrary<std::string>()));
  }
};

template <>
struct Arbitrary<Edge> {
  static Gen<Edge> arbitrary() {
    return gen::build<Edge>(gen::set(&Edge::src_id, gen::arbitrary<std::string>()),
                            gen::set(&Edge::dst_id, gen::arbitrary<std::string>()),
                            gen::set(&Edge::label, gen::arbitrary<std::string>()),
                            gen::set(&Edge::weight, gen::just(1.0f)),
                            gen::set(&Edge::properties_json, gen::just(std::string(""))));
  }
};

} // namespace rc

bool test_v5_upsert_node_and_unescape_parity() {
  auto kv = GraphStore::CreateReliableKVStore(64, 4);
  GraphStore gs(kv, 1);
  gs.context()->setQuotas(/*max_nodes=*/2, /*max_edges=*/0);

  const std::string id1 = "ns:node\\1";
  const std::string id2 = "a\\:b:c\\d";
  const std::string id3 = "overflow:node";

  gs.AddNode({id1, R"({"v":"1"})"});
  CHECK(gs.context()->nodeCount() == 1, "AddNode increments nodeCount to 1");
  gs.UpdateNode({id1, R"({"v":"2"})"});
  CHECK(gs.context()->nodeCount() == 1, "UpdateNode on existing node keeps nodeCount 1");
  auto got1 = gs.GetNode(id1);
  CHECK(got1.has_value() && got1->properties_json == R"({"v":"2"})",
        "UpdateNode updated payload");

  gs.AddNode({id2, "{}"});
  CHECK(gs.context()->nodeCount() == 2, "Second AddNode increments nodeCount to 2");
  gs.UpdateNode({id2, R"({"k":"ok"})"});
  CHECK(gs.context()->nodeCount() == 2, "UpdateNode at quota succeeds for existing node");

  bool add_rejected = false;
  try {
    gs.AddNode({id3, "{}"});
  } catch (const std::runtime_error &) {
    add_rejected = true;
  }
  CHECK(add_rejected, "AddNode rejects over-quota new node");
  CHECK(!gs.GetNode(id3).has_value(), "Rejected AddNode did not write to KV");
  CHECK(gs.context()->nodeCount() == 2, "Rejected AddNode kept nodeCount unchanged");

  bool update_rejected = false;
  try {
    gs.UpdateNode({id3, "{}"});
  } catch (const std::runtime_error &) {
    update_rejected = true;
  }
  CHECK(update_rejected, "UpdateNode rejects over-quota new node");
  CHECK(!gs.GetNode(id3).has_value(), "Rejected UpdateNode did not write to KV");

  gs.SetNodeEmbedding(id1, {1.0f, 0.0f});
  gs.SetNodeEmbedding(id2, {0.8f, 0.6f});

  auto exact_hits = gs.SearchSimilarNodes({1.0f, 0.0f}, 2);
  CHECK(exact_hits.size() == 2, "Exact search returned 2 escaped-id nodes");
  CHECK(exact_hits[0].first == id1 && exact_hits[1].first == id2,
        "Exact search unescaped ':' and '\\' accurately");

  CHECK(gs.EnableVectorIndex(/*dim=*/2, 8, 16, 64, 32), "EnableVectorIndex succeeded");
  auto ann_hits = gs.SearchSimilarNodesAnn({1.0f, 0.0f}, 2);
  CHECK(ann_hits.has_value() && ann_hits->size() == 2,
        "ANN search returned 2 escaped-id nodes");
  CHECK((*ann_hits)[0].first == exact_hits[0].first &&
            (*ann_hits)[1].first == exact_hits[1].first,
        "ANN and exact search return identical unescaped node IDs");

  PASS("v5_upsert_node_and_unescape_parity");
  return true;
}

bool test_v5_graphrag_parallel_thresholds() {
  auto kv = GraphStore::CreateReliableKVStore(64, 4);
  GraphStore serial_gs(kv, /*n_threads=*/1);
  GraphStore parallel_gs(kv, /*n_threads=*/2);

  for (const std::string &id : {"e1", "e2", "h1a", "h2a", "h1b", "h2b"}) {
    serial_gs.AddNode({id, "{}"});
  }
  serial_gs.SetNodeEmbedding("e1", {1.0f, 0.0f});
  serial_gs.SetNodeEmbedding("e2", {0.9f, 0.1f});
  serial_gs.AddEdge({"e1", "h1a", "to", 1.0f, "{}"});
  serial_gs.AddEdge({"h1a", "h2a", "to", 1.0f, "{}"});
  serial_gs.AddEdge({"e2", "h1b", "to", 1.0f, "{}"});
  serial_gs.AddEdge({"h1b", "h2b", "to", 1.0f, "{}"});

  const std::vector<float> q = {1.0f, 0.0f};
  auto entries = parallel_gs.SearchSimilarNodes(q, 2);
  CHECK(entries.size() == 2 && entries[0].first != entries[1].first,
        "Precondition: at least 2 distinct entry nodes");

  std::atomic<int> hook_calls {0};
  std::atomic<int> on_worker_calls {0};
  std::atomic<int> lock_free_calls {0};
  const std::thread::id caller_tid = std::this_thread::get_id();
  parallel_gs.setWorkerHookForTest([&]() {
    hook_calls.fetch_add(1, std::memory_order_relaxed);
    if (std::this_thread::get_id() != caller_tid) {
      on_worker_calls.fetch_add(1, std::memory_order_relaxed);
    }
    std::shared_lock<std::shared_mutex> sl(parallel_gs.context()->mutex(),
                                           std::try_to_lock);
    if (sl.owns_lock()) {
      lock_free_calls.fetch_add(1, std::memory_order_relaxed);
    }
  });

  auto ids_of = [](const std::vector<Node> &nodes) {
    std::vector<std::string> ids;
    ids.reserve(nodes.size());
    for (const auto &n : nodes) {
      ids.push_back(n.node_id);
    }
    return ids;
  };

  // 1. 单向量 + hop_depth = 1 -> 串行（不触发 worker hook）
  hook_calls.store(0);
  auto single_h1_par = parallel_gs.GraphRAGQuery(q, 2, 1);
  auto single_h1_ser = serial_gs.GraphRAGQuery(q, 2, 1);
  CHECK(hook_calls.load() == 0, "Single-vector hop=1 must stay serial");
  CHECK(ids_of(single_h1_par) == ids_of(single_h1_ser),
        "Single-vector hop=1 matches serial order");

  // 2. 单向量 + hop_depth = 2 -> 并行（触发 worker hook，调用线程不持写锁）
  hook_calls.store(0);
  on_worker_calls.store(0);
  lock_free_calls.store(0);
  auto single_h2_par = parallel_gs.GraphRAGQuery(q, 2, 2);
  auto single_h2_ser = serial_gs.GraphRAGQuery(q, 2, 2);
  CHECK(hook_calls.load() == 2, "Single-vector hop=2 runs BFS on thread pool");
  CHECK(on_worker_calls.load() == 2 && lock_free_calls.load() == 2,
        "Single-vector hop=2 worker runs off caller thread without exclusive graph lock");
  CHECK(ids_of(single_h2_par) == ids_of(single_h2_ser),
        "Single-vector hop=2 matches serial order");

  // 3. 批量（单查询向量，vector_top_k=2）+ hop_depth = 1 -> 并行 BFS
  const std::vector<std::vector<float>> batch_q = {q};
  hook_calls.store(0);
  on_worker_calls.store(0);
  auto batch_h1_par = parallel_gs.GraphRAGQuery(batch_q, 2, 1);
  auto batch_h1_ser = serial_gs.GraphRAGQuery(batch_q, 2, 1);
  CHECK(hook_calls.load() == 2 && on_worker_calls.load() == 2,
        "Batch query hop=1 runs BFS on thread pool");
  CHECK(ids_of(batch_h1_par) == ids_of(batch_h1_ser),
        "Batch query hop=1 matches serial order");

  // 4. 批量（单查询向量，vector_top_k=2）+ hop_depth = 2 -> 并行 BFS
  hook_calls.store(0);
  on_worker_calls.store(0);
  auto batch_h2_par = parallel_gs.GraphRAGQuery(batch_q, 2, 2);
  auto batch_h2_ser = serial_gs.GraphRAGQuery(batch_q, 2, 2);
  CHECK(hook_calls.load() == 2 && on_worker_calls.load() == 2,
        "Batch query hop=2 runs BFS on thread pool");
  CHECK(ids_of(batch_h2_par) == ids_of(batch_h2_ser),
        "Batch query hop=2 matches serial order");

  parallel_gs.setWorkerHookForTest(nullptr);
  PASS("v5_graphrag_parallel_thresholds");
  return true;
}

bool test_v5_shard_filtered_graph_maintenance() {
  auto kv = GraphStore::CreateReliableKVStore(64, 8);
  std::vector<float> big_vec(128, 0.25f);
  for (int i = 0; i < 50; ++i) {
    kv->put("user:k" + std::to_string(i), "payload_" + std::to_string(i));
    kv->vectorPut("vec:ext_" + std::to_string(i), big_vec);
  }

  GraphStore gs(kv, 1);
  CHECK(gs.context()->nodeCount() == 0 && gs.context()->edgeCount() == 0,
        "GraphContext init ignores non-graph and vec: keys");
  CHECK(!gs.context()->needsRepair(), "Fresh context with external keys is consistent");

  const std::string target = "esc:node\\x";
  const std::string p1 = "peer:1";
  const std::string p2 = "peer:2";
  gs.AddNode({target, "{}"});
  gs.AddNode({p1, "{}"});
  gs.AddNode({p2, "{}"});
  gs.SetNodeEmbedding(target, big_vec);
  gs.SetNodeEmbedding(p1, big_vec);

  gs.AddEdge({target, target, "self", 1.0f, "{}"});
  gs.AddEdge({target, p1, "l1", 1.0f, "{}"});
  gs.AddEdge({target, p1, "l2", 1.0f, "{}"});
  gs.AddEdge({p2, target, "in:1", 1.0f, "{}"});
  gs.AddEdge({p1, p2, "keep", 1.0f, "{}"});

  CHECK(gs.context()->nodeCount() == 3 && gs.context()->edgeCount() == 5,
        "Node/edge counts accurate before rebuild");
  CHECK(gs.VerifyDerivedState(), "Derived state consistent before rebuild");

  // 破坏邻接表与边计数器后重建
  kv->remove("adj:out:peer\\:1");
  kv->remove("adj:in:peer\\:2");
  kv->remove("ec:peer\\:1:peer\\:2");
  CHECK(!gs.VerifyDerivedState(), "Corruption detected before rebuild");

  gs.RebuildAdjacencyList();
  CHECK(gs.VerifyDerivedState(), "RebuildAdjacencyList restored consistency");
  const std::vector<std::string> expected_out {target, p1};
  CHECK(gs.GetOutNeighbors(target) == expected_out, "Rebuild preserves edge key order");
  CHECK(gs.context()->nodeCount() == 3 && gs.context()->edgeCount() == 5,
        "RebuildAdjacencyList preserved node/edge counts");
  CHECK(kv->get("user:k0").has_value() && !kv->vectorGet("vec:ext_0").empty(),
        "RebuildAdjacencyList left non-graph and external vec: keys untouched");

  // 删除含转义字符、自环、多标签入/出边的节点
  gs.DeleteNode(target);
  CHECK(gs.VerifyDerivedState(), "Derived state consistent after DeleteNode");
  CHECK(gs.context()->nodeCount() == 2 && gs.context()->edgeCount() == 1,
        "DeleteNode decremented node and edge counts accurately");
  CHECK(gs.GetOutNeighbors(p2).empty(), "Incoming predecessor out-adj cleaned");
  CHECK(gs.GetInNeighbors(p1).empty(), "Outgoing neighbor in-adj cleaned");
  auto p1_out = gs.GetOutNeighbors(p1);
  CHECK(p1_out.size() == 1 && p1_out[0] == p2, "Unrelated edge preserved");
  CHECK(kv->get("user:k0").has_value() && !kv->vectorGet("vec:ext_0").empty(),
        "DeleteNode left non-graph and external vec: keys untouched");

  PASS("v5_shard_filtered_graph_maintenance");
  return true;
}

// ── Property-Based Tests
// ──────────────────────────────────────────────────────

/**
 * Property 7：邻接表一致性不变量
 *
 * 对任意边 (src, dst, label)：
 *   AddEdge 后：dst ∈ GetOutNeighbors(src) 且 src ∈ GetInNeighbors(dst)
 *   DeleteEdge 后（无其他边）：dst ∉ GetOutNeighbors(src) 且 src ∉
 * GetInNeighbors(dst)
 *
 * Validates: Requirements 4.1, 4.2, 4.3
 */
static bool run_property7() {
  // Feature: graph-on-kv, Property 7: 邻接表一致性不变量
  bool p7a = rc::check("Property 7a: AddEdge 后邻接表包含对应条目", [](const Edge &e) {
    auto kv = std::make_shared<GraphKVStore>(1024, 4);
    GraphStore gs(kv);
    gs.AddEdge(e);

    auto out = gs.GetOutNeighbors(e.src_id);
    auto in = gs.GetInNeighbors(e.dst_id);

    RC_ASSERT(std::find(out.begin(), out.end(), e.dst_id) != out.end());
    RC_ASSERT(std::find(in.begin(), in.end(), e.src_id) != in.end());
  });

  // DeleteEdge 后（单条边），邻接表条目消失
  bool p7b = rc::check(
      "Property 7b: DeleteEdge 后（无其他边）邻接表条目消失", [](const Edge &e) {
        auto kv = std::make_shared<GraphKVStore>(1024, 4);
        GraphStore gs(kv);
        gs.AddEdge(e);
        gs.DeleteEdge(e.src_id, e.dst_id, e.label);

        auto out = gs.GetOutNeighbors(e.src_id);
        auto in = gs.GetInNeighbors(e.dst_id);

        RC_ASSERT(std::find(out.begin(), out.end(), e.dst_id) == out.end());
        RC_ASSERT(std::find(in.begin(), in.end(), e.src_id) == in.end());
      });

  // 多条边：只要 (src,dst) 间还有其他 label 的边，邻接表条目保留
  bool p7c =
      rc::check("Property 7c: 多 label 边删一条后邻接表条目保留",
                [](const Edge &e, const std::string &other_label) {
                  RC_PRE(other_label != e.label); // 确保两条边 label 不同

                  auto kv = std::make_shared<GraphKVStore>(1024, 4);
                  GraphStore gs(kv);

                  Edge e2 = e;
                  e2.label = other_label;

                  gs.AddEdge(e);
                  gs.AddEdge(e2);

                  // 删除其中一条
                  gs.DeleteEdge(e.src_id, e.dst_id, e.label);

                  // 另一条还在，邻接表应保留
                  auto out = gs.GetOutNeighbors(e.src_id);
                  auto in = gs.GetInNeighbors(e.dst_id);

                  RC_ASSERT(std::find(out.begin(), out.end(), e.dst_id) != out.end());
                  RC_ASSERT(std::find(in.begin(), in.end(), e.src_id) != in.end());
                });

  return p7a && p7b && p7c;
}

/**
 * Property 8：DeleteNode 完整性
 *
 * 对任意已存在的节点（含邻接表和 embedding），DeleteNode 后：
 *   GetNode            → nullopt
 *   GetNodeEmbedding   → 空 vector
 *   GetOutNeighbors    → 空列表
 *   GetInNeighbors     → 空列表
 *
 * Validates: Requirements 2.5, 7.4
 */
static bool run_property8() {
  // Feature: graph-on-kv, Property 8: DeleteNode 完整性
  bool p8a =
      rc::check("Property 8a: DeleteNode 后 GetNode 返回 nullopt", [](const Node &n) {
        auto kv = std::make_shared<GraphKVStore>(1024, 4);
        GraphStore gs(kv);
        gs.AddNode(n);
        gs.DeleteNode(n.node_id);
        RC_ASSERT(!gs.GetNode(n.node_id).has_value());
      });

  bool p8b =
      rc::check("Property 8b: DeleteNode 后 GetNodeEmbedding 返回空", [](const Node &n) {
        auto kv = std::make_shared<GraphKVStore>(1024, 4);
        GraphStore gs(kv);
        gs.AddNode(n);
        gs.SetNodeEmbedding(n.node_id, {1.0f, 2.0f, 3.0f});
        gs.DeleteNode(n.node_id);
        RC_ASSERT(gs.GetNodeEmbedding(n.node_id).empty());
      });

  bool p8c = rc::check(
      "Property 8c: DeleteNode 后 GetOutNeighbors/GetInNeighbors 返回空",
      [](const Node &n, const std::string &neighbor_id) {
        RC_PRE(n.node_id != neighbor_id);

        auto kv = std::make_shared<GraphKVStore>(1024, 4);
        GraphStore gs(kv);

        gs.AddNode(n);
        gs.AddNode({neighbor_id, "{}"});

        // n -> neighbor (out-edge) and neighbor -> n (in-edge)
        gs.AddEdge({n.node_id, neighbor_id, "LINK", 1.0f, ""});
        gs.AddEdge({neighbor_id, n.node_id, "BACK", 1.0f, ""});

        gs.DeleteNode(n.node_id);

        RC_ASSERT(gs.GetOutNeighbors(n.node_id).empty());
        RC_ASSERT(gs.GetInNeighbors(n.node_id).empty());

        // 邻居的邻接表中也不再包含被删节点
        auto neighbor_out = gs.GetOutNeighbors(neighbor_id);
        auto neighbor_in = gs.GetInNeighbors(neighbor_id);
        RC_ASSERT(std::find(neighbor_out.begin(), neighbor_out.end(), n.node_id) ==
                  neighbor_out.end());
        RC_ASSERT(std::find(neighbor_in.begin(), neighbor_in.end(), n.node_id) ==
                  neighbor_in.end());
      });

  return p8a && p8b && p8c;
}

// ── Property 14: RebuildAdjacencyList 修复一致性 ─────────────────────────────

/**
 * Property 14：RebuildAdjacencyList 修复一致性
 *
 * 随机删除部分邻接表条目后调用 RebuildAdjacencyList()，Property 7 重新成立：
 *   对所有存在的边 (src, dst, label)：
 *     dst ∈ GetOutNeighbors(src)
 *     src ∈ GetInNeighbors(dst)
 *
 * Feature: graph-on-kv, Property 14: RebuildAdjacencyList 修复一致性
 * Validates: Requirement 10.4
 */
static bool run_property14() {
  // Feature: graph-on-kv, Property 14: RebuildAdjacencyList 修复一致性
  // Validates: Requirement 10.4
  return rc::check(
      "Property 14: RebuildAdjacencyList 后 Property 7 重新成立",
      [](const std::vector<Edge> &edges, const std::vector<bool> &corrupt_flags) {
        RC_PRE(!edges.empty());

        auto kv = std::make_shared<GraphKVStore>(1024, 4);
        GraphStore gs(kv);

        // Step 1: 添加所有边（同时建立邻接表）
        for (const auto &e : edges) {
          gs.AddEdge(e);
        }

        // Step 2: 随机破坏部分邻接表条目
        // 收集所有涉及的节点 ID，然后按 corrupt_flags 决定是否删除其邻接表
        std::vector<std::string> node_ids;
        for (const auto &e : edges) {
          node_ids.push_back(e.src_id);
          node_ids.push_back(e.dst_id);
        }
        // 去重
        std::sort(node_ids.begin(), node_ids.end());
        node_ids.erase(std::unique(node_ids.begin(), node_ids.end()), node_ids.end());

        // 通过共享的 kv 指针直接删除 adj:out: 和 adj:in: 键来模拟崩溃后的不一致
        for (size_t i = 0; i < node_ids.size(); ++i) {
          bool should_corrupt = corrupt_flags.empty()
                                  ? (i % 2 == 0)
                                  : corrupt_flags[i % corrupt_flags.size()];

          if (should_corrupt) {
            // 直接通过 kv 删除邻接表键，模拟崩溃导致的邻接表丢失
            kv->remove("adj:out:" + node_ids[i]);
            kv->remove("adj:in:" + node_ids[i]);
          }
        }

        // Step 3: 调用 RebuildAdjacencyList 修复
        gs.RebuildAdjacencyList();

        // Step 4: 验证 Property 7 重新成立
        // 对所有添加的边，邻接表一致性不变量必须成立
        for (const auto &e : edges) {
          // 边数据仍然存在（RebuildAdjacencyList 不删边）
          auto got = gs.GetEdge(e.src_id, e.dst_id, e.label);
          RC_ASSERT(got.has_value());

          auto out = gs.GetOutNeighbors(e.src_id);
          auto in = gs.GetInNeighbors(e.dst_id);

          RC_ASSERT(std::find(out.begin(), out.end(), e.dst_id) != out.end());
          RC_ASSERT(std::find(in.begin(), in.end(), e.src_id) != in.end());
        }
      });
}

// ── main
// ──────────────────────────────────────────────────────────────────────

int main() {
  std::cout << "=== Phase 2 Unit Tests ===\n\n";

  int passed = 0, failed = 0;

  auto run = [&](bool (*fn)(), const char *name) {
    try {
      if (fn())
        ++passed;
      else
        ++failed;
    } catch (const std::exception &ex) {
      std::cerr << "[FAIL] " << name << " threw: " << ex.what() << "\n";
      ++failed;
    }
  };

  run(test_adj_add_edge_updates_adj, "adj_add_edge_updates_adj");
  run(test_adj_delete_edge_removes_adj, "adj_delete_edge_removes_adj");
  run(test_adj_multi_label_dedup, "adj_multi_label_dedup");
  run(test_adj_empty_neighbors, "adj_empty_neighbors");
  run(test_delete_node_cascades_adj, "delete_node_cascades_adj");
  run(test_delete_node_removes_embedding, "delete_node_removes_embedding");
  run(test_graphrag_result_ordering, "graphrag_result_ordering");
  run(test_graphrag_ordering_missing_nodes_and_ann,
      "graphrag_ordering_missing_nodes_and_ann");
  run(test_v5_upsert_node_and_unescape_parity, "v5_upsert_node_and_unescape_parity");
  run(test_v5_graphrag_parallel_thresholds, "v5_graphrag_parallel_thresholds");
  run(test_v5_shard_filtered_graph_maintenance, "v5_shard_filtered_graph_maintenance");

  std::cout << "\n=== Unit Test Results: " << passed << " passed, " << failed
            << " failed ===\n";

  // ── Property-Based Tests ──────────────────────────────────────────────────
  std::cout << "\n=== Phase 2 Property-Based Tests ===\n\n";

  int pbt_failed = 0;

  // Property 7: 邻接表一致性不变量 (Validates: Requirements 4.1, 4.2, 4.3)
  if (!run_property7())
    ++pbt_failed;

  // Property 8: DeleteNode 完整性 (Validates: Requirements 2.5, 7.4)
  if (!run_property8())
    ++pbt_failed;

  // Property 14: RebuildAdjacencyList 修复一致性 (Validates: Requirement 10.4)
  if (!run_property14())
    ++pbt_failed;

  if (pbt_failed == 0) {
    std::cout << "\n[PASS] All property-based tests passed.\n";
  } else {
    std::cerr << "\n[FAIL] " << pbt_failed << " property test suite(s) failed.\n";
  }

  int total_failed = failed + pbt_failed;
  std::cout << "\n=== Total: " << passed << " unit tests passed, " << (3 - pbt_failed)
            << "/3 PBT suites passed ===\n";
  return total_failed == 0 ? 0 : 1;
}
