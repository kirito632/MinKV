/**
 * Graph HTTP Server
 *
 * 轻量级 HTTP Server，只暴露 Graph-on-KV 接口，并与 HttpServer 共享
 * `graph_http_handlers` 的请求解析、校验与响应逻辑。
 *
 * 接口：
 *   POST /graph/add_node
 *     {"node_id":"...","properties_json":"...","embedding":[...]}
 *   POST /graph/add_edge
 *     {"src_id":"...","dst_id":"...","label":"...","weight":1.0,"properties_json":"..."}
 *   POST /graph/rag_query
 *     {"query_embedding":[...],"vector_top_k":3,"hop_depth":2}
 *     或 {"query_embeddings":[[...],[...]],"vector_top_k":3,"hop_depth":2}
 *   GET  /health
 *
 * 编译：
 *   cmake --build build --target graph_http_server
 *
 * 运行：
 *   ./build/bin/graph_http_server [port]   默认 8081
 */

#include <csignal>
#include <cstdlib>
#include <iostream>
#include <memory>

#include "../graph/graph_store.h"
#include "graph_http_handlers.h"
#include "httplib.h"

using namespace minkv::graph;
using namespace minkv::server;

int main(int argc, char *argv[]) {
  int port = 8081;
  if (argc >= 2) {
    port = std::atoi(argv[1]);
  }

  // 使用可靠图 KV（禁止隐式 LRU 淘汰图元数据）初始化 GraphStore
  auto kv = GraphStore::CreateReliableKVStore(65536, 16);
  auto gs = std::make_shared<GraphStore>(kv);

  httplib::Server svr;
  register_graph_http_server_routes(svr, gs);

  std::signal(SIGINT, [](int) { std::exit(0); });
  std::signal(SIGTERM, [](int) { std::exit(0); });

  std::cout << "[GraphHTTPServer] listening on 0.0.0.0:" << port << "\n";
  std::cout << "  POST /graph/add_node\n";
  std::cout << "  POST /graph/add_edge\n";
  std::cout << "  POST /graph/rag_query\n";
  std::cout << "  GET  /health\n\n";

  svr.listen("0.0.0.0", port);
  return 0;
}
