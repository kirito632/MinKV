/**
 * Phase 1 测试：GraphStore Node/Edge CRUD
 *
 * 单元测试：
 *   - Node 序列化往返（含空字段、特殊字符）
 *   - Edge 序列化往返（含 weight、特殊字符）
 *   - AdjList 序列化往返（含空列表、含转义字符的 ID）
 *   - GraphStore Node CRUD（AddNode/GetNode/UpdateNode/DeleteNode）
 *   - GraphStore Edge CRUD（AddEdge/GetEdge/DeleteEdge）
 *   - Key 转义（node_id 含 ':' 时不影响其他节点）
 *
 * Property-Based Tests (rapidcheck)：
 *   - Property 5: Node CRUD 往返 — AddNode(n); GetNode(id) == n；未添加的 id
 * 返回 nullopt Validates: Requirements 2.1, 2.2, 2.3
 *   - Property 6: Edge CRUD 往返 — AddEdge(e); GetEdge(src,dst,label) ==
 * e；未添加的边返回 nullopt Validates: Requirements 3.1, 3.2, 3.3
 */

#include <rapidcheck.h>

#include <algorithm>
#include <atomic>
#include <cassert>
#include <chrono>
#include <cmath>
#include <future>
#include <iostream>
#include <map>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "../test_temp_dir.h"
#include "core/sharded_cache.h"
#include "graph/graph_serializer.h"
#include "graph/graph_store.h"
#include "persistence/checkpoint_manager.h"

using namespace minkv::graph;
using GraphKVStore = minkv::db::ShardedCache<std::string, std::string>;

// ── 辅助宏
// ────────────────────────────────────────────────────────────────────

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

// ── GraphSerializer 测试
// ──────────────────────────────────────────────────────

bool test_node_serializer_roundtrip() {
  Node n;
  n.node_id = "alice";
  n.properties_json = R"({"name":"Alice","age":30})";

  auto data = GraphSerializer::SerializeNode(n);
  auto n2 = GraphSerializer::DeserializeNode(data);

  CHECK(n2 == n, "Node roundtrip: basic");
  PASS("Node serializer roundtrip (basic)");
  return true;
}

bool test_node_serializer_empty_props() {
  Node n;
  n.node_id = "empty_node";
  n.properties_json = "";

  auto n2 = GraphSerializer::DeserializeNode(GraphSerializer::SerializeNode(n));
  CHECK(n2 == n, "Node roundtrip: empty properties_json");
  PASS("Node serializer roundtrip (empty props)");
  return true;
}

bool test_node_serializer_special_chars() {
  Node n;
  n.node_id = "user:123"; // 含 ':'
  n.properties_json = R"({"key":"val:ue","x":1})";

  auto n2 = GraphSerializer::DeserializeNode(GraphSerializer::SerializeNode(n));
  CHECK(n2 == n, "Node roundtrip: special chars in id/props");
  PASS("Node serializer roundtrip (special chars)");
  return true;
}

bool test_edge_serializer_roundtrip() {
  Edge e;
  e.src_id = "alice";
  e.dst_id = "bob";
  e.label = "KNOWS";
  e.weight = 0.75f;
  e.properties_json = R"({"since":2020})";

  auto e2 = GraphSerializer::DeserializeEdge(GraphSerializer::SerializeEdge(e));
  CHECK(e2 == e, "Edge roundtrip: basic");
  PASS("Edge serializer roundtrip (basic)");
  return true;
}

bool test_edge_serializer_default_weight() {
  Edge e;
  e.src_id = "a";
  e.dst_id = "b";
  e.label = "LINK";
  // weight defaults to 1.0f
  e.properties_json = "";

  auto e2 = GraphSerializer::DeserializeEdge(GraphSerializer::SerializeEdge(e));
  CHECK(e2 == e, "Edge roundtrip: default weight");
  CHECK(std::fabs(e2.weight - 1.0f) < 1e-6f, "Edge default weight preserved");
  PASS("Edge serializer roundtrip (default weight)");
  return true;
}

bool test_adjlist_serializer_roundtrip() {
  std::vector<std::string> ids = {"alice", "bob", "charlie"};
  auto json = GraphSerializer::SerializeAdjList(ids);
  auto ids2 = GraphSerializer::DeserializeAdjList(json);
  CHECK(ids == ids2, "AdjList roundtrip: basic");
  PASS("AdjList serializer roundtrip (basic)");
  return true;
}

bool test_adjlist_serializer_empty() {
  std::vector<std::string> ids;
  auto json = GraphSerializer::SerializeAdjList(ids);
  // [二进制格式] SerializeAdjList 使用紧凑二进制格式而非 JSON，
  // 空列表序列化为 [4B count=0] 共 4 字节，而非 JSON 的 "[]"
  CHECK(json.size() == 4, "AdjList empty serializes to 4 bytes (count=0)");
  auto ids2 = GraphSerializer::DeserializeAdjList(json);
  CHECK(ids2.empty(), "AdjList empty roundtrip");
  PASS("AdjList serializer roundtrip (empty)");
  return true;
}

bool test_adjlist_serializer_special_chars() {
  // IDs with quotes and backslashes
  std::vector<std::string> ids = {R"(id"1)", R"(id\2)"};
  auto ids2 = GraphSerializer::DeserializeAdjList(GraphSerializer::SerializeAdjList(ids));
  CHECK(ids == ids2, "AdjList roundtrip: special chars");
  PASS("AdjList serializer roundtrip (special chars)");
  return true;
}

// ── GraphStore Node CRUD 测试
// ─────────────────────────────────────────────────

static std::shared_ptr<GraphKVStore> make_kv() {
  return std::make_shared<GraphKVStore>(1024, 4);
}

bool test_node_add_get() {
  auto kv = make_kv();
  GraphStore gs(kv);

  Node n {"node1", R"({"x":1})"};
  gs.AddNode(n);

  auto got = gs.GetNode("node1");
  CHECK(got.has_value(), "GetNode: should find added node");
  CHECK(*got == n, "GetNode: value matches");
  PASS("Node AddNode/GetNode");
  return true;
}

bool test_node_get_missing() {
  auto kv = make_kv();
  GraphStore gs(kv);

  auto got = gs.GetNode("nonexistent");
  CHECK(!got.has_value(), "GetNode: missing node returns nullopt");
  PASS("Node GetNode (missing)");
  return true;
}

bool test_node_update() {
  auto kv = make_kv();
  GraphStore gs(kv);

  Node n {"node1", R"({"x":1})"};
  gs.AddNode(n);

  Node updated {"node1", R"({"x":99})"};
  gs.UpdateNode(updated);

  auto got = gs.GetNode("node1");
  CHECK(got.has_value(), "UpdateNode: node still exists");
  CHECK(*got == updated, "UpdateNode: value updated");
  PASS("Node UpdateNode");
  return true;
}

bool test_node_delete() {
  auto kv = make_kv();
  GraphStore gs(kv);

  Node n {"node1", R"({})"};
  gs.AddNode(n);
  gs.DeleteNode("node1");

  auto got = gs.GetNode("node1");
  CHECK(!got.has_value(), "DeleteNode: node gone after delete");
  PASS("Node DeleteNode");
  return true;
}

bool test_node_key_escaping() {
  // node_id with ':' should not collide with other keys
  auto kv = make_kv();
  GraphStore gs(kv);

  Node n1 {"a:b", R"({"id":"a:b"})"};
  Node n2 {"a", R"({"id":"a"})"};
  gs.AddNode(n1);
  gs.AddNode(n2);

  auto got1 = gs.GetNode("a:b");
  auto got2 = gs.GetNode("a");
  CHECK(got1.has_value() && *got1 == n1, "Key escaping: a:b node correct");
  CHECK(got2.has_value() && *got2 == n2, "Key escaping: a node correct");
  PASS("Node key escaping (colon in node_id)");
  return true;
}

// ── GraphStore Edge CRUD 测试
// ─────────────────────────────────────────────────

bool test_edge_add_get() {
  auto kv = make_kv();
  GraphStore gs(kv);

  Edge e {"alice", "bob", "KNOWS", 0.9f, R"({"since":2021})"};
  gs.AddEdge(e);

  auto got = gs.GetEdge("alice", "bob", "KNOWS");
  CHECK(got.has_value(), "GetEdge: should find added edge");
  CHECK(*got == e, "GetEdge: value matches");
  PASS("Edge AddEdge/GetEdge");
  return true;
}

bool test_edge_get_missing() {
  auto kv = make_kv();
  GraphStore gs(kv);

  auto got = gs.GetEdge("x", "y", "LABEL");
  CHECK(!got.has_value(), "GetEdge: missing edge returns nullopt");
  PASS("Edge GetEdge (missing)");
  return true;
}

bool test_edge_delete() {
  auto kv = make_kv();
  GraphStore gs(kv);

  Edge e {"alice", "bob", "KNOWS", 1.0f, ""};
  gs.AddEdge(e);
  gs.DeleteEdge("alice", "bob", "KNOWS");

  auto got = gs.GetEdge("alice", "bob", "KNOWS");
  CHECK(!got.has_value(), "DeleteEdge: edge gone after delete");
  PASS("Edge DeleteEdge");
  return true;
}

bool test_edge_multi_label() {
  // Same src/dst, different labels → independent edges
  auto kv = make_kv();
  GraphStore gs(kv);

  Edge e1 {"a", "b", "KNOWS", 1.0f, ""};
  Edge e2 {"a", "b", "LIKES", 0.5f, ""};
  gs.AddEdge(e1);
  gs.AddEdge(e2);

  auto got1 = gs.GetEdge("a", "b", "KNOWS");
  auto got2 = gs.GetEdge("a", "b", "LIKES");
  CHECK(got1.has_value() && *got1 == e1, "Multi-label: KNOWS edge correct");
  CHECK(got2.has_value() && *got2 == e2, "Multi-label: LIKES edge correct");
  PASS("Edge multi-label independence");
  return true;
}

bool test_edge_label_escaping() {
  // label with ':' should not break key parsing
  auto kv = make_kv();
  GraphStore gs(kv);

  Edge e {"src", "dst", "TYPE:A", 1.0f, ""};
  gs.AddEdge(e);

  auto got = gs.GetEdge("src", "dst", "TYPE:A");
  CHECK(got.has_value() && *got == e, "Edge label escaping: TYPE:A");
  PASS("Edge label key escaping (colon in label)");
  return true;
}

bool test_graph_context_sharing_isolation_and_recreation() {
  auto kv1 = make_kv();
  auto kv2 = make_kv();

  {
    auto ctx1 = GraphContext::forStore(kv1);
    GraphStore gs1(ctx1);
    GraphStore gs2(kv1); // 旧构造方式委托 GraphContext::forStore
    GraphStore gs3(kv2);

    CHECK(gs1.context().get() == ctx1.get(), "Context ctor keeps passed context");
    CHECK(gs2.context().get() == ctx1.get(),
          "Legacy ctor shares same GraphContext for same KV");
    CHECK(gs3.context().get() != ctx1.get(),
          "Different KV stores get independent GraphContext");

    // 持 kv1 的图写锁时，不同 KV (kv2) 互不阻塞
    {
      std::unique_lock<std::shared_mutex> hold_kv1(ctx1->mutex());
      std::promise<bool> kv2_done;
      auto kv2_fut = kv2_done.get_future();
      std::thread t([&]() {
        gs3.AddNode(Node {"other_node", "{}"});
        auto got = gs3.GetNode("other_node");
        kv2_done.set_value(got.has_value() && got->node_id == "other_node");
      });
      CHECK(kv2_fut.wait_for(std::chrono::milliseconds(500)) == std::future_status::ready,
            "Different KV store must not block on kv1 graph lock");
      CHECK(kv2_fut.get(), "kv2 write/read succeeded while kv1 locked");
      t.join();
    }

    gs1.AddNode(Node {"n1", "{}"});
    gs2.AddNode(Node {"n2", "{}"});
    gs1.AddEdge(Edge {"n1", "n2", "L1", 1.0f, ""});
    gs2.AddEdge(Edge {"n1", "n2", "L2", 1.0f, ""});
    CHECK(ctx1->nodeCount() == 2, "Shared context tracks nodeCount == 2");
    CHECK(ctx1->edgeCount() == 2, "Shared context tracks edgeCount == 2");
  }

  // 旧实例和旧上下文全部释放后，重新获取上下文可从 KV 重建计数
  auto ctx1_recreated = GraphContext::forStore(kv1);
  CHECK(ctx1_recreated->nodeCount() == 2, "Recreated context rebuilds nodeCount == 2");
  CHECK(ctx1_recreated->edgeCount() == 2, "Recreated context rebuilds edgeCount == 2");

  PASS("GraphContext sharing, isolation, and recreation");
  return true;
}

bool test_edge_overwrite_missing_delete_self_loop_colon_and_delete_node() {
  auto kv = make_kv();
  GraphStore gs(kv);
  auto ctx = gs.context();

  gs.AddNode(Node {"a:1", R"({"name":"a"})"});
  gs.AddNode(Node {"b:2", R"({"name":"b"})"});
  gs.AddNode(Node {"c:3", R"({"name":"c"})"});
  gs.SetNodeEmbedding("a:1", {1.0f, 0.0f});
  gs.SetNodeEmbedding("b:2", {0.0f, 1.0f});

  // 1) 覆盖同一标签：只改属性，不递增计数
  gs.AddEdge(Edge {"a:1", "b:2", "L:1", 1.0f, R"({"v":1})"});
  gs.AddEdge(Edge {"a:1", "b:2", "L:1", 2.5f, R"({"v":2})"});
  auto got_e = gs.GetEdge("a:1", "b:2", "L:1");
  CHECK(got_e.has_value() && std::fabs(got_e->weight - 2.5f) < 1e-6f &&
            got_e->properties_json == R"({"v":2})",
        "Overwrite same label updates properties and weight");
  CHECK(ctx->edgeCount() == 1, "Overwrite same label does not increment edgeCount");
  CHECK(kv->get("ec:a\\:1:b\\:2").value_or("") == "1",
        "Overwrite same label keeps ec == 1");

  // 2) 删除不存在标签：不影响计数和邻接
  gs.DeleteEdge("a:1", "b:2", "NO_SUCH_LABEL");
  CHECK(gs.GetEdge("a:1", "b:2", "L:1").has_value(),
        "Delete missing label keeps existing edge");
  CHECK(ctx->edgeCount() == 1, "Delete missing label keeps edgeCount == 1");
  CHECK(kv->get("ec:a\\:1:b\\:2").value_or("") == "1",
        "Delete missing label keeps ec == 1");
  CHECK(gs.GetOutNeighbors("a:1") == std::vector<std::string> {"b:2"},
        "Delete missing label keeps adj:out");
  CHECK(gs.GetInNeighbors("b:2") == std::vector<std::string> {"a:1"},
        "Delete missing label keeps adj:in");

  // 3) 多标签 + 自环 + 入边
  gs.AddEdge(Edge {"a:1", "b:2", "L:2", 1.0f, ""});
  gs.AddEdge(Edge {"a:1", "a:1", "SELF:1", 1.0f, ""});
  gs.AddEdge(Edge {"a:1", "a:1", "SELF:2", 1.0f, ""});
  gs.AddEdge(Edge {"c:3", "a:1", "IN:1", 1.0f, ""});
  CHECK(ctx->edgeCount() == 5, "Multi-label + self-loop + incoming edgeCount == 5");
  CHECK(kv->get("ec:a\\:1:b\\:2").value_or("") == "2", "Multi-label ec == 2");
  CHECK(kv->get("ec:a\\:1:a\\:1").value_or("") == "2", "Self-loop multi-label ec == 2");

  // 删除一条自环，另一条自环仍保留邻接与计数
  gs.DeleteEdge("a:1", "a:1", "SELF:1");
  CHECK(ctx->edgeCount() == 4, "Delete one self-loop decrements edgeCount to 4");
  CHECK(kv->get("ec:a\\:1:a\\:1").value_or("") == "1", "Remaining self-loop ec == 1");
  auto out_a = gs.GetOutNeighbors("a:1");
  auto in_a = gs.GetInNeighbors("a:1");
  CHECK(std::find(out_a.begin(), out_a.end(), "a:1") != out_a.end(),
        "Self-loop still in adj:out");
  CHECK(std::find(in_a.begin(), in_a.end(), "a:1") != in_a.end(),
        "Self-loop still in adj:in");

  // 4) 删除含冒号节点 a:1：清理节点、向量、入边、出边、自环、多标签及全部 ec
  gs.DeleteNode("a:1");
  CHECK(!gs.GetNode("a:1").has_value(), "Deleted node gone");
  CHECK(gs.GetNodeEmbedding("a:1").empty(), "Deleted node embedding gone");
  CHECK(gs.GetNodeEmbedding("b:2").size() == 2, "Other node embedding preserved");
  CHECK(!gs.GetEdge("a:1", "b:2", "L:1").has_value(), "Out edge L:1 gone");
  CHECK(!gs.GetEdge("a:1", "b:2", "L:2").has_value(), "Out edge L:2 gone");
  CHECK(!gs.GetEdge("a:1", "a:1", "SELF:2").has_value(), "Self-loop gone");
  CHECK(!gs.GetEdge("c:3", "a:1", "IN:1").has_value(), "In edge gone");
  CHECK(gs.GetOutNeighbors("a:1").empty(), "Deleted node adj:out empty");
  CHECK(gs.GetInNeighbors("a:1").empty(), "Deleted node adj:in empty");
  CHECK(gs.GetInNeighbors("b:2").empty(), "Neighbor adj:in cleaned");
  CHECK(gs.GetOutNeighbors("c:3").empty(), "Predecessor adj:out cleaned");
  CHECK(!kv->get("ec:a\\:1:b\\:2").has_value(), "Out ec cleaned");
  CHECK(!kv->get("ec:c\\:3:a\\:1").has_value(), "In ec cleaned");
  CHECK(!kv->get("ec:a\\:1:a\\:1").has_value(), "Self-loop ec cleaned");
  CHECK(ctx->nodeCount() == 2, "nodeCount == 2 after DeleteNode");
  CHECK(ctx->edgeCount() == 0, "edgeCount == 0 after DeleteNode");

  // 5) 删除节点后继续写边并验证 RebuildAdjacencyList
  gs.AddEdge(Edge {"b:2", "c:3", "BC:1", 1.0f, ""});
  kv->remove("adj:out:b\\:2");
  kv->put("ec:b\\:2:c\\:3", "99");
  gs.RebuildAdjacencyList();
  CHECK(gs.GetOutNeighbors("b:2") == std::vector<std::string> {"c:3"},
        "Rebuild restores adj:out");
  CHECK(gs.GetInNeighbors("c:3") == std::vector<std::string> {"b:2"},
        "Rebuild restores adj:in");
  CHECK(kv->get("ec:b\\:2:c\\:3").value_or("") == "1", "Rebuild restores ec == 1");
  CHECK(ctx->nodeCount() == 2 && ctx->edgeCount() == 1,
        "Rebuild restores nodeCount and edgeCount");

  PASS("Edge overwrite, missing delete, self-loop, colon IDs, DeleteNode & rebuild");
  return true;
}

bool test_concurrent_interleaved_delete_last_and_add_label() {
  auto kv = make_kv();
  GraphStore gs1(kv);
  GraphStore gs2(GraphContext::forStore(kv));

  gs1.AddNode(Node {"u:1", "{}"});
  gs1.AddNode(Node {"v:2", "{}"});
  gs1.AddNode(Node {"w:3", "{}"});
  gs1.AddEdge(Edge {"u:1", "v:2", "L1", 1.0f, ""});
  gs1.AddEdge(Edge {"v:2", "w:3", "VW", 1.0f, ""});

  std::atomic<bool> stop_reader {false};
  std::thread t1([&]() {
    for (int i = 0; i < 300; ++i) {
      gs1.DeleteEdge("u:1", "v:2", "L1");
      gs1.AddEdge(Edge {"u:1", "v:2", "L1", 1.0f, ""});
      if (i % 3 == 0) {
        gs1.DeleteEdge("u:1", "v:2", "L1");
      }
    }
  });
  std::thread t2([&]() {
    for (int i = 0; i < 300; ++i) {
      gs2.AddEdge(Edge {"u:1", "v:2", "L2", 1.0f, ""});
      gs2.DeleteEdge("u:1", "v:2", "L2");
      if (i % 2 == 0) {
        gs2.AddEdge(Edge {"u:1", "v:2", "L2", 1.0f, ""});
      }
    }
  });
  std::thread reader([&]() {
    while (!stop_reader.load(std::memory_order_acquire)) {
      (void)gs1.KHopNeighbors("u:1", 2);
      (void)gs2.GetOutNeighbors("u:1");
      (void)gs2.GetInNeighbors("v:2");
    }
  });

  t1.join();
  t2.join();
  stop_reader.store(true, std::memory_order_release);
  reader.join();

  // 静止后从边集合 e:* 推导预期邻接、计数与 BFS
  auto all_data = kv->export_all_data();
  std::map<std::pair<std::string, std::string>, size_t> expected_pair_counts;
  std::map<std::string, std::set<std::string>> expected_out;
  std::map<std::string, std::set<std::string>> expected_in;
  size_t expected_total_edges = 0;

  for (const auto &[k, v] : all_data) {
    if (k.size() >= 2 && k[0] == 'e' && k[1] == ':') {
      Edge e = GraphSerializer::DeserializeEdge(v);
      expected_pair_counts[{e.src_id, e.dst_id}]++;
      expected_out[e.src_id].insert(e.dst_id);
      expected_in[e.dst_id].insert(e.src_id);
      ++expected_total_edges;
    }
  }

  CHECK(gs1.context()->edgeCount() == expected_total_edges,
        "Quiescent edgeCount matches actual edge set");

  for (const std::string &node : {"u:1", "v:2", "w:3"}) {
    auto out_vec = gs1.GetOutNeighbors(node);
    auto in_vec = gs1.GetInNeighbors(node);
    std::set<std::string> out_set(out_vec.begin(), out_vec.end());
    std::set<std::string> in_set(in_vec.begin(), in_vec.end());
    CHECK(out_set == expected_out[node], "Quiescent adj:out matches edge set");
    CHECK(in_set == expected_in[node], "Quiescent adj:in matches edge set");
  }

  auto uv_count = expected_pair_counts[{"u:1", "v:2"}];
  auto uv_ec_kv = kv->get("ec:u\\:1:v\\:2");
  if (uv_count == 0) {
    CHECK(!uv_ec_kv.has_value(), "ec key removed when pair count == 0");
  } else {
    CHECK(uv_ec_kv.has_value() && std::stoull(*uv_ec_kv) == uv_count,
          "ec key matches pair count");
  }

  auto bfs = gs1.KHopNeighbors("u:1", 2);
  if (uv_count > 0) {
    CHECK(bfs.size() == 2 && bfs["v:2"] == 1 && bfs["w:3"] == 2,
          "Quiescent BFS reaches v:2 (1) and w:3 (2)");
  } else {
    CHECK(bfs.empty(), "Quiescent BFS is empty when u:1->v:2 has no edges");
  }

  PASS("Concurrent interleaved DeleteEdge(last) + AddEdge(new label)");
  return true;
}

bool test_graphrag_worker_pause_does_not_hold_graph_lock() {
  auto kv = make_kv();
  GraphStore gs(kv, 4);

  gs.AddNode(Node {"e1", R"({"role":"entry"})"});
  gs.AddNode(Node {"e2", R"({"role":"entry"})"});
  gs.AddNode(Node {"h1", R"({"role":"hop1"})"});
  gs.AddNode(Node {"h2", R"({"role":"hop2"})"});
  gs.SetNodeEmbedding("e1", {1.0f, 0.0f, 0.0f});
  gs.SetNodeEmbedding("e2", {0.9f, 0.1f, 0.0f});
  gs.AddEdge(Edge {"e1", "h1", "LINK", 1.0f, ""});
  gs.AddEdge(Edge {"h1", "h2", "LINK", 1.0f, ""});
  gs.AddEdge(Edge {"e2", "h1", "LINK", 1.0f, ""});

  // 1) 单向量 GraphRAGQuery 并发 BFS 路径暂停 worker，写线程可立即进入
  {
    std::atomic<bool> paused_once {false};
    std::promise<void> worker_entered;
    auto worker_entered_fut = worker_entered.get_future();
    std::promise<void> release_worker;
    auto release_worker_fut = release_worker.get_future().share();

    gs.setWorkerHookForTest([&]() {
      if (!paused_once.exchange(true, std::memory_order_acq_rel)) {
        worker_entered.set_value();
        release_worker_fut.wait();
      }
    });

    std::vector<Node> rag_result;
    std::thread querier([&]() {
      rag_result = gs.GraphRAGQuery(std::vector<float> {1.0f, 0.0f, 0.0f}, 2, 2);
    });

    CHECK(
        worker_entered_fut.wait_for(std::chrono::seconds(2)) == std::future_status::ready,
        "Single-vector GraphRAG worker started");

    std::promise<void> writer_done;
    auto writer_done_fut = writer_done.get_future();
    std::thread writer([&]() {
      gs.AddNode(Node {"writer_single", "{}"});
      gs.AddEdge(Edge {"e1", "writer_single", "CONCURRENT", 1.0f, ""});
      writer_done.set_value();
    });

    CHECK(writer_done_fut.wait_for(std::chrono::milliseconds(500)) ==
              std::future_status::ready,
          "Writer entered while single-vector GraphRAG caller waited on futures");
    writer.join();

    release_worker.set_value();
    querier.join();
    gs.setWorkerHookForTest(nullptr);

    CHECK(rag_result.size() >= 4, "Single-vector GraphRAGQuery returned expected nodes");
  }

  // 2) 批量 GraphRAGQuery 并发检索路径暂停 worker，写线程可立即进入
  {
    std::atomic<bool> paused_once {false};
    std::promise<void> worker_entered;
    auto worker_entered_fut = worker_entered.get_future();
    std::promise<void> release_worker;
    auto release_worker_fut = release_worker.get_future().share();

    gs.setWorkerHookForTest([&]() {
      if (!paused_once.exchange(true, std::memory_order_acq_rel)) {
        worker_entered.set_value();
        release_worker_fut.wait();
      }
    });

    std::vector<std::vector<float>> queries = {{1.0f, 0.0f, 0.0f}, {0.9f, 0.1f, 0.0f}};
    std::vector<Node> batch_result;
    std::thread querier([&]() { batch_result = gs.GraphRAGQuery(queries, 2, 2); });

    CHECK(
        worker_entered_fut.wait_for(std::chrono::seconds(2)) == std::future_status::ready,
        "Batch GraphRAG worker started");

    std::promise<void> writer_done;
    auto writer_done_fut = writer_done.get_future();
    std::thread writer([&]() {
      gs.AddNode(Node {"writer_batch", "{}"});
      writer_done.set_value();
    });

    CHECK(writer_done_fut.wait_for(std::chrono::milliseconds(500)) ==
              std::future_status::ready,
          "Writer entered while batch GraphRAG caller waited on futures");
    writer.join();

    release_worker.set_value();
    querier.join();
    gs.setWorkerHookForTest(nullptr);

    CHECK(batch_result.size() >= 4, "Batch GraphRAGQuery returned expected nodes");
  }

  // 3) 串行回退（n_threads = 0 和 n_threads = 1）
  {
    GraphStore serial0(kv, 0);
    GraphStore serial1(kv, 1);
    auto r0 = serial0.GraphRAGQuery(std::vector<float> {1.0f, 0.0f, 0.0f}, 2, 2);
    auto r1 = serial1.GraphRAGQuery(
        std::vector<std::vector<float>> {{1.0f, 0.0f, 0.0f}, {0.9f, 0.1f, 0.0f}}, 2, 2);
    CHECK(r0.size() >= 4 && r1.size() >= 4,
          "Serial fallback GraphRAG queries return expected nodes");
  }

  PASS("GraphRAG worker pause releases graph lock + serial fallback");
  return true;
}

// ── Arbitrary 生成器（供 rapidcheck 使用）────────────────────────────────────

namespace rc {

// Node 生成器：node_id 和 properties_json 可以是任意字符串（含 ':'）
template <>
struct Arbitrary<Node> {
  static Gen<Node> arbitrary() {
    return gen::build<Node>(
        gen::set(&Node::node_id, gen::arbitrary<std::string>()),
        gen::set(&Node::properties_json, gen::arbitrary<std::string>()));
  }
};

// Edge 生成器：weight 过滤掉 NaN/Inf（NaN != NaN，无法做往返相等断言）
template <>
struct Arbitrary<Edge> {
  static Gen<Edge> arbitrary() {
    auto finite_float =
        gen::suchThat(gen::arbitrary<float>(), [](float f) { return std::isfinite(f); });
    return gen::build<Edge>(
        gen::set(&Edge::src_id, gen::arbitrary<std::string>()),
        gen::set(&Edge::dst_id, gen::arbitrary<std::string>()),
        gen::set(&Edge::label, gen::arbitrary<std::string>()),
        gen::set(&Edge::weight, finite_float),
        gen::set(&Edge::properties_json, gen::arbitrary<std::string>()));
  }
};

} // namespace rc

// ── Property-Based Tests
// ──────────────────────────────────────────────────────

/**
 * Property 5: Node CRUD 往返
 *
 * 对任意合法的 Node n：
 *   AddNode(n); GetNode(n.node_id) 应返回与 n 等价的对象
 *
 * 对任意未添加的 node_id（与 n.node_id 不同）：
 *   GetNode(other_id) 应返回 nullopt
 *
 * Validates: Requirements 2.1, 2.2, 2.3
 */
static bool run_property5() {
  // Feature: graph-on-kv, Property 5: Node CRUD 往返
  bool p5a = rc::check("Property 5a: AddNode(n); GetNode(id) == n", [](const Node &n) {
    auto kv = std::make_shared<GraphKVStore>(1024, 4);
    GraphStore gs(kv);
    gs.AddNode(n);
    auto got = gs.GetNode(n.node_id);
    RC_ASSERT(got.has_value());
    RC_ASSERT(*got == n);
  });

  // 未添加的 node_id 返回 nullopt
  // 生成两个不同的 node_id，只添加其中一个
  bool p5b = rc::check("Property 5b: GetNode(未添加的 id) == nullopt",
                       [](const Node &n, const std::string &other_id) {
                         RC_PRE(n.node_id != other_id); // 确保 other_id 与 n.node_id 不同
                         auto kv = std::make_shared<GraphKVStore>(1024, 4);
                         GraphStore gs(kv);
                         gs.AddNode(n);
                         auto got = gs.GetNode(other_id);
                         RC_ASSERT(!got.has_value());
                       });

  return p5a && p5b;
}

/**
 * Property 6: Edge CRUD 往返
 *
 * 对任意合法的 Edge e：
 *   AddEdge(e); GetEdge(src, dst, label) 应返回与 e 等价的对象
 *
 * 对任意未添加的边三元组（与 e 的三元组不完全相同）：
 *   GetEdge(other_src, other_dst, other_label) 应返回 nullopt
 *
 * Validates: Requirements 3.1, 3.2, 3.3
 */
static bool run_property6() {
  // Feature: graph-on-kv, Property 6: Edge CRUD 往返
  bool p6a = rc::check("Property 6a: AddEdge(e); GetEdge(src,dst,label) == e",
                       [](const Edge &e) {
                         auto kv = std::make_shared<GraphKVStore>(1024, 4);
                         GraphStore gs(kv);
                         gs.AddEdge(e);
                         auto got = gs.GetEdge(e.src_id, e.dst_id, e.label);
                         RC_ASSERT(got.has_value());
                         RC_ASSERT(*got == e);
                       });

  // 未添加的边三元组返回 nullopt
  // 通过改变 label 来保证三元组不同（最简单的方式）
  bool p6b = rc::check("Property 6b: GetEdge(未添加的三元组) == nullopt",
                       [](const Edge &e, const std::string &other_label) {
                         // 确保 other_label 与 e.label 不同，从而三元组不同
                         RC_PRE(other_label != e.label);
                         auto kv = std::make_shared<GraphKVStore>(1024, 4);
                         GraphStore gs(kv);
                         gs.AddEdge(e);
                         // 查询相同 src/dst 但不同 label 的边，应返回 nullopt
                         auto got = gs.GetEdge(e.src_id, e.dst_id, other_label);
                         RC_ASSERT(!got.has_value());
                       });

  return p6a && p6b;
}

bool test_t10_reliable_no_eviction_and_recovery() {
  // 1. 普通 KV 默认 kLru（单分片容量 2 时写入第 3 个键会淘汰）
  {
    auto lru_kv = std::make_shared<GraphKVStore>(2, 1);
    assert(lru_kv->eviction_policy() == minkv::db::EvictionPolicy::kLru);
    lru_kv->put("a", "1");
    lru_kv->put("b", "2");
    lru_kv->put("c", "3");
    assert(lru_kv->size() == 2);
  }

  // 2. 可靠图模式（kNoEviction）：集中写入同一小分片（容量
  // 2，单分片），超过普通容量仍全部保留并可恢复
  minkv_test::ScopedTempDir temp("graph_t10_reliable");
  const std::string dir = temp.child("data");
  constexpr int kNodes = 15;
  {
    auto kv = GraphStore::CreateReliableKVStore(/*initial_capacity_per_shard=*/2,
                                                /*shard_count=*/1);
    assert(kv->eviction_policy() == minkv::db::EvictionPolicy::kNoEviction);
    kv->enable_persistence(dir, 10);

    GraphStore gs(kv, 1);
    for (int i = 0; i < kNodes; ++i) {
      gs.AddNode(Node {"n" + std::to_string(i), "{}"});
    }
    for (int i = 0; i + 1 < kNodes; ++i) {
      gs.AddEdge(
          Edge {"n" + std::to_string(i), "n" + std::to_string(i + 1), "next", 1.0});
    }

    assert(gs.context()->nodeCount() == kNodes);
    assert(gs.context()->edgeCount() == kNodes - 1);
    assert(kv->size() > 2); // 远超普通单分片容量 2

    minkv::db::SimpleCheckpointManager<std::string, std::string>::CheckpointConfig cfg;
    cfg.data_dir = dir;
    cfg.auto_cleanup = false;
    minkv::db::SimpleCheckpointManager<std::string, std::string> cm(kv.get(), cfg);
    assert(cm.checkpoint_now());
    kv->disable_persistence();
  }

  // 重启到新的小容量 kNoEviction 实例并恢复
  {
    auto kv2 = GraphStore::CreateReliableKVStore(/*initial_capacity_per_shard=*/2,
                                                 /*shard_count=*/1);
    kv2->enable_persistence(dir, 10);
    minkv::db::SimpleCheckpointManager<std::string, std::string>::CheckpointConfig cfg;
    cfg.data_dir = dir;
    cfg.auto_cleanup = false;
    minkv::db::SimpleCheckpointManager<std::string, std::string> cm(kv2.get(), cfg);
    assert(cm.recover_from_disk());

    GraphStore gs2(kv2, 1);
    assert(!gs2.context()->needsRepair());
    assert(gs2.context()->nodeCount() == kNodes);
    assert(gs2.context()->edgeCount() == kNodes - 1);
    for (int i = 0; i < kNodes; ++i) {
      assert(gs2.GetNode("n" + std::to_string(i)).has_value());
    }
    auto path = gs2.FindPath("n0", "n" + std::to_string(kNodes - 1));
    assert(path.size() == kNodes);
  }
  return true;
}

bool test_t10_quotas_net_delta_and_no_partial_write() {
  auto kv = GraphStore::CreateReliableKVStore(4, 2);
  GraphStore gs(kv, 1);
  gs.context()->setQuotas(/*max_nodes=*/2, /*max_edges=*/2);

  gs.AddNode(Node {"a", R"({"role":"Person"})"});
  gs.AddNode(Node {"b", R"({"role":"Person"})"});
  assert(gs.context()->nodeCount() == 2);

  // 超限拒绝，且在首次 KV 写入前拒绝（不产生部分写入）
  bool node_rejected = false;
  try {
    gs.AddNode(Node {"c", R"({"role":"Person"})"});
  } catch (const std::runtime_error &) {
    node_rejected = true;
  }
  assert(node_rejected);
  assert(!kv->get("n:c").has_value());
  assert(gs.context()->nodeCount() == 2);
  assert(!gs.context()->needsRepair());

  // 满额时覆盖已有节点允许（净增量为 0）
  gs.AddNode(Node {"a", R"({"role":"UpdatedPerson"})"});
  gs.UpdateNode(Node {"b", R"({"role":"UpdatedPerson"})"});
  assert(gs.context()->nodeCount() == 2);
  assert(gs.GetNode("a")->properties_json == R"({"role":"UpdatedPerson"})");

  // 删除后重加允许
  gs.DeleteNode("b");
  assert(gs.context()->nodeCount() == 1);
  gs.AddNode(Node {"c", R"({"role":"Person"})"});
  assert(gs.context()->nodeCount() == 2);

  // 边配额测试
  gs.AddEdge(Edge {"a", "c", "l1", 1.0});
  gs.AddEdge(Edge {"a", "c", "l2", 2.0});
  assert(gs.context()->edgeCount() == 2);

  bool edge_rejected = false;
  try {
    gs.AddEdge(Edge {"c", "a", "l3", 3.0});
  } catch (const std::runtime_error &) {
    edge_rejected = true;
  }
  assert(edge_rejected);
  assert(!kv->get("e:c:a:l3").has_value());
  assert(!kv->get("adj:out:c").has_value());
  assert(!kv->get("adj:in:a").has_value());
  assert(!kv->get("ec:c:a").has_value());
  assert(gs.context()->edgeCount() == 2);
  assert(!gs.context()->needsRepair());

  // 满额时覆盖已有标签允许（净增量为 0）
  gs.AddEdge(Edge {"a", "c", "l1", 9.5});
  assert(gs.context()->edgeCount() == 2);
  assert(std::abs(gs.GetEdge("a", "c", "l1")->weight - 9.5) < 1e-6);

  // 删除后重加允许
  gs.DeleteEdge("a", "c", "l2");
  assert(gs.context()->edgeCount() == 1);
  gs.AddEdge(Edge {"c", "a", "l3", 3.0});
  assert(gs.context()->edgeCount() == 2);
  assert(gs.VerifyDerivedState());
  return true;
}

bool test_t10_mid_op_failures_block_traversal_and_restart_rebuild() {
  minkv_test::ScopedTempDir temp("graph_t10_faults");

  const GraphStore::AddEdgeFailStage stages[] = {
      GraphStore::AddEdgeFailStage::kAfterEdgePut,
      GraphStore::AddEdgeFailStage::kMidAdjacencyUpdate,
      GraphStore::AddEdgeFailStage::kBeforeEdgeCountUpdate,
  };

  for (size_t idx = 0; idx < 3; ++idx) {
    const std::string dir = temp.child("stage_" + std::to_string(idx));
    {
      auto kv = GraphStore::CreateReliableKVStore(4, 2);
      kv->enable_persistence(dir, 10);
      GraphStore gs(kv, 1);

      gs.AddNode(Node {"a", "{}"});
      gs.AddNode(Node {"b", "{}"});
      gs.AddNode(Node {"c", "{}"});
      gs.SetNodeEmbedding("a", {1.0f, 0.0f});
      gs.AddEdge(Edge {"a", "b", "base", 1.0});

      // 注入中间阶段失败
      gs.setAddEdgeFailStageForTest(stages[idx]);
      bool failed = false;
      try {
        gs.AddEdge(Edge {"b", "c", "injected", 1.0});
      } catch (const std::runtime_error &) {
        failed = true;
      }
      assert(failed);
      assert(gs.context()->needsRepair());

      // 未修复前阻止所有遍历操作
      auto expect_blocked = [](auto &&fn) {
        bool threw = false;
        try {
          fn();
        } catch (const std::runtime_error &) {
          threw = true;
        }
        assert(threw);
      };
      expect_blocked([&]() { (void)gs.GetOutNeighbors("a"); });
      expect_blocked([&]() { (void)gs.GetInNeighbors("b"); });
      expect_blocked([&]() { (void)gs.KHopNeighbors("a", 2); });
      expect_blocked([&]() { (void)gs.FindPath("a", "c"); });
      expect_blocked(
          [&]() { (void)gs.GraphRAGQuery(std::vector<float> {1.0f, 0.0f}, 1, 1); });

      kv->disable_persistence();
    }

    // 重启并从磁盘恢复：新 GraphContext 自动校验并发现派生态不一致
    {
      auto kv2 = GraphStore::CreateReliableKVStore(4, 2);
      kv2->enable_persistence(dir, 10);
      minkv::db::SimpleCheckpointManager<std::string, std::string>::CheckpointConfig cfg;
      cfg.data_dir = dir;
      cfg.auto_cleanup = false;
      minkv::db::SimpleCheckpointManager<std::string, std::string> cm(kv2.get(), cfg);
      assert(cm.recover_from_disk());

      GraphStore gs2(kv2, 1);
      assert(gs2.context()->needsRepair());
      assert(!gs2.VerifyDerivedState());

      bool blocked_after_restart = false;
      try {
        (void)gs2.KHopNeighbors("a", 2);
      } catch (const std::runtime_error &) {
        blocked_after_restart = true;
      }
      assert(blocked_after_restart);

      // 从边记录重建派生数据，并验证可重复执行（幂等）
      gs2.RebuildAdjacencyList();
      assert(!gs2.context()->needsRepair());
      assert(gs2.VerifyDerivedState());
      assert(gs2.context()->nodeCount() == 3);
      assert(gs2.context()->edgeCount() == 2);
      auto path = gs2.FindPath("a", "c");
      assert((path == std::vector<std::string> {"a", "b", "c"}));

      // 第二次重建仍保持完全一致
      gs2.RebuildAdjacencyList();
      assert(!gs2.context()->needsRepair());
      assert(gs2.VerifyDerivedState());
      assert(gs2.context()->edgeCount() == 2);
      assert((gs2.FindPath("a", "c") == std::vector<std::string> {"a", "b", "c"}));
    }
  }
  return true;
}

// ── main
// ──────────────────────────────────────────────────────────────────────

int main() {
  std::cout << "=== Phase 1 Unit Tests ===\n\n";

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

  // Serializer tests
  run(test_node_serializer_roundtrip, "node_serializer_roundtrip");
  run(test_node_serializer_empty_props, "node_serializer_empty_props");
  run(test_node_serializer_special_chars, "node_serializer_special_chars");
  run(test_edge_serializer_roundtrip, "edge_serializer_roundtrip");
  run(test_edge_serializer_default_weight, "edge_serializer_default_weight");
  run(test_adjlist_serializer_roundtrip, "adjlist_serializer_roundtrip");
  run(test_adjlist_serializer_empty, "adjlist_serializer_empty");
  run(test_adjlist_serializer_special_chars, "adjlist_serializer_special_chars");

  // GraphStore Node CRUD
  run(test_node_add_get, "node_add_get");
  run(test_node_get_missing, "node_get_missing");
  run(test_node_update, "node_update");
  run(test_node_delete, "node_delete");
  run(test_node_key_escaping, "node_key_escaping");

  // GraphStore Edge CRUD
  run(test_edge_add_get, "edge_add_get");
  run(test_edge_get_missing, "edge_get_missing");
  run(test_edge_delete, "edge_delete");
  run(test_edge_multi_label, "edge_multi_label");
  run(test_edge_label_escaping, "edge_label_escaping");

  // T08: GraphContext, edge/node consistency, concurrency & GraphRAG lock boundary
  run(test_graph_context_sharing_isolation_and_recreation,
      "graph_context_sharing_isolation_and_recreation");
  run(test_edge_overwrite_missing_delete_self_loop_colon_and_delete_node,
      "edge_overwrite_missing_delete_self_loop_colon_and_delete_node");
  run(test_concurrent_interleaved_delete_last_and_add_label,
      "concurrent_interleaved_delete_last_and_add_label");
  run(test_graphrag_worker_pause_does_not_hold_graph_lock,
      "graphrag_worker_pause_does_not_hold_graph_lock");

  // T10: Reliable graph kNoEviction, net-delta quotas & mid-op failure recovery
  run(test_t10_reliable_no_eviction_and_recovery,
      "t10_reliable_no_eviction_and_recovery");
  run(test_t10_quotas_net_delta_and_no_partial_write,
      "t10_quotas_net_delta_and_no_partial_write");
  run(test_t10_mid_op_failures_block_traversal_and_restart_rebuild,
      "t10_mid_op_failures_block_traversal_and_restart_rebuild");

  std::cout << "\n=== Unit Test Results: " << passed << " passed, " << failed
            << " failed ===\n";

  // ── Property-Based Tests ──────────────────────────────────────────────────
  std::cout << "\n=== Phase 1 Property-Based Tests ===\n\n";

  int pbt_failed = 0;

  // Property 5: Node CRUD 往返 (Validates: Requirements 2.1, 2.2, 2.3)
  if (!run_property5())
    ++pbt_failed;

  // Property 6: Edge CRUD 往返 (Validates: Requirements 3.1, 3.2, 3.3)
  if (!run_property6())
    ++pbt_failed;

  if (pbt_failed == 0) {
    std::cout << "\n[PASS] All property-based tests passed.\n";
  } else {
    std::cerr << "\n[FAIL] " << pbt_failed << " property test(s) failed.\n";
  }

  int total_failed = failed + pbt_failed;
  std::cout << "\n=== Total: " << (passed) << " unit tests, " << (2 - pbt_failed)
            << "/2 PBT suites passed ===\n";
  return total_failed == 0 ? 0 : 1;
}
