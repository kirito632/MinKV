#include <cassert>
#include <iostream>
#include <memory>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include <nlohmann/json.hpp>

#include "core/minkv.h"
#include "graph/graph_store.h"
#include "server/graph_http_handlers.h"
#include "server/http_server.h"

using json = nlohmann::json;
using namespace minkv;
using namespace minkv::graph;
using namespace minkv::server;

namespace {

struct ParityEndpoint {
  std::string name;
  std::function<void(const std::string &, const std::string &, httplib::Response &)> post;
  std::function<void(httplib::Response &)> get_health;
  std::string expected_service;
};

httplib::Request make_post_req(const std::string &path, const std::string &body) {
  httplib::Request req;
  req.method = "POST";
  req.path = path;
  req.body = body;
  return req;
}

std::set<std::string> extract_node_ids(const json &body) {
  std::set<std::string> ids;
  for (const auto &n : body.at("nodes")) {
    ids.insert(n.at("node_id").get<std::string>());
  }
  return ids;
}

void assert_same_response(const httplib::Response &a,
                          const httplib::Response &b,
                          bool exact_body = true) {
  assert(a.status == b.status);
  assert(a.get_header_value("Content-Type") == b.get_header_value("Content-Type"));
  json ja = json::parse(a.body);
  json jb = json::parse(b.body);
  if (exact_body) {
    assert(ja == jb);
  } else {
    assert(ja.at("success") == jb.at("success"));
  }
}

void test_graph_parity_via_dispatch_and_loopback() {
  std::cout << "[Test] Graph HTTP parity (HttpServer vs graph_http_server)...\n";

  // 1) Full HttpServer entrypoint
  std::shared_ptr<MinKV<std::string, std::string>> kv_full(
      MinKV<std::string, std::string>::create(1024, 4));
  auto gs_kv_full = GraphStore::CreateReliableKVStore(1024, 4);
  auto gs_full = std::make_shared<GraphStore>(gs_kv_full, 2);
  HttpServer full_server(kv_full, gs_full, "127.0.0.1", 0);

  // 2) Standalone graph_http_server entrypoint (same route registration + loopback)
  auto gs_kv_standalone = GraphStore::CreateReliableKVStore(1024, 4);
  auto gs_standalone = std::make_shared<GraphStore>(gs_kv_standalone, 2);
  httplib::Server standalone_svr;
  register_graph_http_server_routes(standalone_svr, gs_standalone);
  int standalone_port = standalone_svr.bind_to_any_port("127.0.0.1");
  assert(standalone_port > 0);
  std::thread standalone_thread([&]() { standalone_svr.listen_after_bind(); });

  auto stop_standalone = [&]() {
    standalone_svr.stop();
    if (standalone_thread.joinable()) {
      standalone_thread.join();
    }
  };

  try {
    httplib::Client standalone_cli("127.0.0.1", standalone_port);
    standalone_cli.set_connection_timeout(2);
    standalone_cli.set_read_timeout(2);

    auto invoke_full = [&](const std::string &path,
                           const std::string &body,
                           httplib::Response &res) {
      httplib::Request req = make_post_req(path, body);
      if (path == "/graph/add_node") {
        full_server.dispatch_graph_add_node_for_test(req, res);
      } else if (path == "/graph/add_edge") {
        full_server.dispatch_graph_add_edge_for_test(req, res);
      } else if (path == "/graph/rag_query") {
        full_server.dispatch_graph_rag_query_for_test(req, res);
      } else {
        assert(false && "unexpected path");
      }
    };

    auto invoke_standalone = [&](const std::string &path,
                                 const std::string &body,
                                 httplib::Response &res) {
      auto r = standalone_cli.Post(path.c_str(), body, "application/json");
      assert(r && "loopback POST to graph_http_server failed");
      res.status = r->status;
      res.body = r->body;
      res.set_header("Content-Type", r->get_header_value("Content-Type"));
    };

    // ---- Health check parity & documented service difference ----
    {
      httplib::Request req;
      httplib::Response res_full;
      full_server.dispatch_health_for_test(req, res_full);
      auto r_standalone = standalone_cli.Get("/health");
      assert(r_standalone && "loopback GET /health failed");

      assert(res_full.status == 200);
      assert(r_standalone->status == 200);

      json jf = json::parse(res_full.body);
      json js = json::parse(r_standalone->body);
      assert(jf.at("status") == "ok");
      assert(js.at("status") == "ok");
      assert(jf.at("service") == kHttpServerServiceName);
      assert(js.at("service") == kGraphHttpServerServiceName);
    }

    // ---- Valid nodes with properties_json metadata and embeddings ----
    const std::vector<std::string> node_payloads = {
        R"({"node_id":"alice","properties_json":"{\"role\":\"engineer\",\"team\":\"core\"}","embedding":[1.0,0.0,0.0]})",
        R"({"node_id":"bob","properties_json":"{\"role\":\"designer\"}","embedding":[0.0,1.0,0.0]})",
        R"({"node_id":"carol","embedding":[0.0,0.0,1.0]})",
        R"({"node_id":"dave","properties_json":"{\"role\":\"lead\"}"})",
    };
    for (const auto &payload : node_payloads) {
      httplib::Response ra, rb;
      invoke_full("/graph/add_node", payload, ra);
      invoke_standalone("/graph/add_node", payload, rb);
      assert(ra.status == 200);
      assert_same_response(ra, rb);
    }

    // ---- Valid edges with metadata ----
    const std::vector<std::string> edge_payloads = {
        R"({"src_id":"alice","dst_id":"dave","label":"WORKS_WITH","weight":0.9,"properties_json":"{\"since\":2024}"})",
        R"({"src_id":"bob","dst_id":"carol","label":"REVIEWS"})",
    };
    for (const auto &payload : edge_payloads) {
      httplib::Response ra, rb;
      invoke_full("/graph/add_edge", payload, ra);
      invoke_standalone("/graph/add_edge", payload, rb);
      assert(ra.status == 200);
      assert_same_response(ra, rb);
    }

    // ---- Single-vector GraphRAG query parity (including properties_json metadata) ----
    {
      const std::string q =
          R"({"query_embedding":[1.0,0.0,0.0],"vector_top_k":1,"hop_depth":1})";
      httplib::Response ra, rb;
      invoke_full("/graph/rag_query", q, ra);
      invoke_standalone("/graph/rag_query", q, rb);
      assert(ra.status == 200);
      assert(rb.status == 200);

      json ja = json::parse(ra.body);
      json jb = json::parse(rb.body);
      assert(ja.at("success") == true);
      assert(jb.at("success") == true);
      assert(ja.at("vector_top_k") == 1);
      assert(ja.at("hop_depth") == 1);
      assert(ja.at("node_count") == 2);
      assert(ja.at("node_count") == jb.at("node_count"));
      assert(extract_node_ids(ja) == (std::set<std::string> {"alice", "dave"}));
      assert(extract_node_ids(jb) == (std::set<std::string> {"alice", "dave"}));

      // Verify properties_json metadata preserved identically
      for (const auto &body : {ja, jb}) {
        bool saw_alice = false;
        bool saw_dave = false;
        for (const auto &n : body.at("nodes")) {
          if (n.at("node_id") == "alice") {
            assert(n.at("properties_json") == R"({"role":"engineer","team":"core"})");
            saw_alice = true;
          } else if (n.at("node_id") == "dave") {
            assert(n.at("properties_json") == R"({"role":"lead"})");
            saw_dave = true;
          }
        }
        assert(saw_alice && saw_dave);
      }
    }

    // ---- Batch-vector GraphRAG query parity (query_embeddings) ----
    {
      const std::string q =
          R"({"query_embeddings":[[1.0,0.0,0.0],[0.0,1.0,0.0]],"vector_top_k":1,"hop_depth":1})";
      httplib::Response ra, rb;
      invoke_full("/graph/rag_query", q, ra);
      invoke_standalone("/graph/rag_query", q, rb);
      assert(ra.status == 200);
      assert(rb.status == 200);

      json ja = json::parse(ra.body);
      json jb = json::parse(rb.body);
      assert(ja.at("success") == true);
      assert(jb.at("success") == true);
      assert(ja.at("node_count") == 4);
      assert(jb.at("node_count") == 4);
      assert(extract_node_ids(ja) ==
             (std::set<std::string> {"alice", "bob", "carol", "dave"}));
      assert(extract_node_ids(jb) ==
             (std::set<std::string> {"alice", "bob", "carol", "dave"}));
    }

    // ---- Invalid request parity (all must return HTTP 400 on both entrypoints) ----
    const std::vector<std::pair<std::string, std::string>> bad_requests = {
        {"/graph/add_node", "{not-json"},
        {"/graph/add_node", "[]"},
        {"/graph/add_node", R"({})"},
        {"/graph/add_node", R"({"node_id":""})"},
        {"/graph/add_node", R"({"node_id":123})"},
        {"/graph/add_node", R"({"node_id":"bad_props","properties_json":{"k":"v"}})"},
        {"/graph/add_node", R"({"node_id":"bad_emb","embedding":[]})"},
        {"/graph/add_node", R"({"node_id":"bad_emb2","embedding":["x"]})"},
        {"/graph/add_edge", "{not-json"},
        {"/graph/add_edge", R"({"src_id":"alice","dst_id":"bob"})"},
        {"/graph/add_edge", R"({"src_id":"","dst_id":"bob","label":"L"})"},
        {"/graph/add_edge", R"({"src_id":"alice","dst_id":"bob","label":"L","weight":"fast"})"},
        {"/graph/add_edge", R"({"src_id":"alice","dst_id":"bob","label":"L","properties_json":42})"},
        {"/graph/rag_query", "{not-json"},
        {"/graph/rag_query", R"({})"},
        {"/graph/rag_query", R"({"query_embedding":[]})"},
        {"/graph/rag_query", R"({"query_embeddings":[]})"},
        {"/graph/rag_query", R"({"query_embeddings":[[]]})"},
        {"/graph/rag_query", R"({"query_embedding":[1.0],"query_embeddings":[[1.0]]})"},
        {"/graph/rag_query", R"({"query_embedding":[1.0],"vector_top_k":0})"},
        {"/graph/rag_query", R"({"query_embedding":[1.0],"hop_depth":-1})"},
        {"/graph/rag_query", R"({"query_embedding":[1.0],"vector_top_k":"3"})"},
    };
    for (const auto &[path, payload] : bad_requests) {
      httplib::Response ra, rb;
      invoke_full(path, payload, ra);
      invoke_standalone(path, payload, rb);
      assert(ra.status == 400);
      assert_same_response(ra, rb);
      json ja = json::parse(ra.body);
      assert(ja.at("success") == false);
      assert(ja.contains("error"));
    }

    // Invalid embedding on /graph/add_node must not have partially created the node
    assert(!gs_full->GetNode("bad_emb").has_value());
    assert(!gs_standalone->GetNode("bad_emb").has_value());

    // ---- HttpServer /vector/put metadata handling & /vector/get schema ----
    {
      // Object metadata accepted for compatibility, explicitly reports metadata_persisted=false
      httplib::Request req_obj = make_post_req(
          "/vector/put",
          R"({"key":"v_obj","embedding":[0.5,0.25],"metadata":{"title":"doc1"}})");
      httplib::Response res_obj;
      full_server.dispatch_vector_put_for_test(req_obj, res_obj);
      assert(res_obj.status == 200);
      json j_obj = json::parse(res_obj.body);
      assert(j_obj.at("success") == true);
      assert(j_obj.at("metadata_persisted") == false);

      // String metadata (MCP Go client format) also accepted
      httplib::Request req_str = make_post_req(
          "/vector/put",
          R"({"key":"v_str","embedding":[0.5,0.25],"metadata":"{\"text\":\"hi\"}"})");
      httplib::Response res_str;
      full_server.dispatch_vector_put_for_test(req_str, res_str);
      assert(res_str.status == 200);
      json j_str = json::parse(res_str.body);
      assert(j_str.at("success") == true);
      assert(j_str.at("metadata_persisted") == false);

      // Invalid metadata type rejected with 400
      httplib::Request req_bad_meta = make_post_req(
          "/vector/put",
          R"({"key":"v_bad","embedding":[0.5,0.25],"metadata":[1,2,3]})");
      httplib::Response res_bad_meta;
      full_server.dispatch_vector_put_for_test(req_bad_meta, res_bad_meta);
      assert(res_bad_meta.status == 400);
      assert(!kv_full->get("v_bad").has_value());

      // /vector/get returns raw embedding without fabricated metadata or timestamp
      httplib::Request req_get;
      req_get.method = "GET";
      req_get.path = "/vector/get";
      req_get.params.emplace("key", "v_obj");
      httplib::Response res_get;
      full_server.dispatch_vector_get_for_test(req_get, res_get);
      assert(res_get.status == 200);
      json j_get = json::parse(res_get.body);
      assert(j_get.at("success") == true);
      assert(j_get.at("dimension") == 2);
      assert(!j_get.contains("metadata"));
      assert(!j_get.contains("timestamp"));
    }

    stop_standalone();
  } catch (...) {
    stop_standalone();
    throw;
  }

  std::cout << "  PASS: HTTP protocol parity (single, batch, metadata, invalid, health)\n";
}

} // namespace

int main() {
  test_graph_parity_via_dispatch_and_loopback();
  std::cout << "All HTTP protocol parity tests passed!\n";
  return 0;
}
