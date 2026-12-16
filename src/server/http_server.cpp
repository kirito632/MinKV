#include "http_server.h"

#include <chrono>
#include <iostream>
#include <sstream>

#include "../base/async_logger.h"

namespace minkv {
namespace server {

HttpServer::HttpServer(std::shared_ptr<MinKV<std::string, std::string>> kv,
                       std::shared_ptr<graph::GraphStore> graph_store,
                       const std::string &host,
                       int port)
    : kv_(kv),
      graph_store_(graph_store),
      host_(host),
      port_(port),
      running_(false),
      server_(std::make_unique<httplib::Server>()) {
  setup_routes(); // 构造时完成路由注册，start() 前不发起监听
}

HttpServer::~HttpServer() {
  stop(); // 析构时确保服务器已停止，防止后台线程悬空
}

// ---- 路由注册 ----

void HttpServer::setup_routes() {
  // KV 基础接口
  server_->Post("/kv/set", [this](const httplib::Request &req, httplib::Response &res) {
    handle_kv_set(req, res);
  });
  server_->Get("/kv/get", [this](const httplib::Request &req, httplib::Response &res) {
    handle_kv_get(req, res);
  });
  server_->Delete("/kv/del", [this](const httplib::Request &req, httplib::Response &res) {
    handle_kv_delete(req, res);
  });

  // 向量接口
  server_->Post("/vector/put",
                [this](const httplib::Request &req, httplib::Response &res) {
                  handle_vector_put(req, res);
                });
  server_->Post("/vector/search",
                [this](const httplib::Request &req, httplib::Response &res) {
                  handle_vector_search(req, res);
                });
  server_->Get("/vector/get",
               [this](const httplib::Request &req, httplib::Response &res) {
                 handle_vector_get(req, res);
               });
  server_->Delete("/vector/delete",
                  [this](const httplib::Request &req, httplib::Response &res) {
                    handle_vector_delete(req, res);
                  });

  // 健康检查
  server_->Get("/health", [](const httplib::Request &req, httplib::Response &res) {
    handle_health_request(req, res, kHttpServerServiceName);
  });

  // 图接口（仅在传入 graph_store_ 时注册，与 graph_http_server 共享处理逻辑）
  register_graph_routes(*server_, graph_store_);
}

// ---- 服务器生命周期管理 ----

bool HttpServer::start() {
  if (running_.load()) {
    LOG_WARN << "[HttpServer] 服务器已在运行中";
    return false;
  }
  std::cout << "[HttpServer] 启动服务器：" << host_ << ":" << port_ << std::endl;
  running_.store(true);
  bool success = server_->listen(host_.c_str(), port_); // 阻塞，直到 stop() 被调用
  running_.store(false);
  return success;
}

bool HttpServer::start_async() {
  if (running_.load()) {
    LOG_WARN << "[HttpServer] 服务器已在运行中";
    return false;
  }
  running_.store(true);
  // 在独立线程中进入事件循环，调用方立即返回
  server_thread_ = std::make_unique<std::thread>([this]() {
    std::cout << "[HttpServer] 启动服务器（异步）：" << host_ << ":" << port_
              << std::endl;
    server_->listen(host_.c_str(), port_);
    running_.store(false);
  });
  // 等待 100ms 确保 httplib 完成端口绑定，避免调用方立即发请求时连接被拒
  std::this_thread::sleep_for(std::chrono::milliseconds(100));
  return true;
}

void HttpServer::stop() {
  if (!running_.load()) {
    return;
  }
  std::cout << "[HttpServer] 正在停止服务器..." << std::endl;
  server_->stop(); // 通知 httplib 事件循环退出
  if (server_thread_ && server_thread_->joinable()) {
    server_thread_->join(); // 等待后台线程完成
  }
  running_.store(false);
  std::cout << "[HttpServer] 服务器已停止" << std::endl;
}

// ---- KV 基础接口处理器 ----

void HttpServer::handle_kv_set(const httplib::Request &req, httplib::Response &res) {
  try {
    json body = json::parse(req.body);
    if (!body.contains("key") || !body.contains("value")) {
      send_error(res, 400, "缺少必填字段：key, value");
      return;
    }
    std::string key = body["key"];
    std::string value = body["value"];
    int64_t ttl_ms = body.value("ttl_ms", (int64_t)0);
    kv_->put(key, value, ttl_ms);
    send_success(res, {{"success", true}, {"key", key}});
  } catch (const json::exception &e) {
    send_error(res, 400, std::string("JSON 解析错误：") + e.what());
  } catch (const std::invalid_argument &e) {
    send_error(res, 400, std::string("参数错误：") + e.what());
  } catch (const std::exception &e) {
    send_error(res, 500, std::string("内部错误：") + e.what());
  }
}

void HttpServer::handle_kv_get(const httplib::Request &req, httplib::Response &res) {
  try {
    if (!req.has_param("key")) {
      send_error(res, 400, "缺少必填查询参数：key");
      return;
    }
    std::string key = req.get_param_value("key");
    auto result = kv_->get(key);
    if (!result) {
      send_error(res, 404, "Key 不存在");
      return;
    }
    send_success(res, {{"success", true}, {"key", key}, {"value", *result}});
  } catch (const std::exception &e) {
    send_error(res, 500, std::string("内部错误：") + e.what());
  }
}

void HttpServer::handle_kv_delete(const httplib::Request &req, httplib::Response &res) {
  try {
    if (!req.has_param("key")) {
      send_error(res, 400, "缺少必填查询参数：key");
      return;
    }
    std::string key = req.get_param_value("key");
    bool ok = kv_->remove(key);
    if (ok) {
      send_success(res, {{"success", true}, {"key", key}});
    } else {
      send_error(res, 404, "Key 不存在");
    }
  } catch (const std::exception &e) {
    send_error(res, 500, std::string("内部错误：") + e.what());
  }
}

// ---- 向量接口处理器 ----

void HttpServer::handle_vector_put(const httplib::Request &req, httplib::Response &res) {
  try {
    json request_body = json::parse(req.body);

    // 校验必填字段
    if (!request_body.contains("key") || !request_body.contains("embedding")) {
      send_error(res, 400, "缺少必填字段：key, embedding");
      return;
    }

    std::string key = request_body["key"];
    std::vector<float> embedding = request_body["embedding"];

    // 校验向量非空且维度一致
    if (embedding.empty()) {
      send_error(res, 400, "向量不能为空");
      return;
    }

    // 可选兼容字段 metadata：允许字符串、对象或 null，但裸向量存储不持久化它。
    bool metadata_supplied = false;
    if (request_body.contains("metadata") && !request_body["metadata"].is_null()) {
      const auto &meta = request_body["metadata"];
      if (!meta.is_string() && !meta.is_object()) {
        send_error(res, 400, "metadata 必须为 JSON 字符串、对象或 null");
        return;
      }
      metadata_supplied = true;
    }

    // 可选字段：TTL，0 表示永不过期
    int64_t ttl_ms = 0;
    if (request_body.contains("ttl_ms")) {
      ttl_ms = request_body["ttl_ms"];
    }

    // 调用 MinKV 向量存储接口
    kv_->vectorPut(key, embedding, ttl_ms);

    json response = {{"success", true},
                     {"message", "向量写入成功"},
                     {"key", key},
                     {"dimension", embedding.size()}};
    if (metadata_supplied) {
      response["metadata_persisted"] = false;
    }
    send_success(res, response);
  } catch (const json::exception &e) {
    send_error(res, 400, std::string("JSON 解析错误：") + e.what());
  } catch (const std::invalid_argument &e) {
    send_error(res, 400, std::string("参数错误：") + e.what());
  } catch (const std::exception &e) {
    send_error(res, 500, std::string("内部错误：") + e.what());
  }
}

void HttpServer::handle_vector_search(const httplib::Request &req,
                                      httplib::Response &res) {
  try {
    json request_body = json::parse(req.body);

    // 校验必填字段
    if (!request_body.contains("query") || !request_body.contains("top_k")) {
      send_error(res, 400, "缺少必填字段：query, top_k");
      return;
    }

    std::vector<float> query = request_body["query"];
    size_t top_k = request_body["top_k"];

    // 校验查询向量非空
    if (query.empty()) {
      send_error(res, 400, "查询向量不能为空");
      return;
    }

    // 可选字段：exact 强制精确扫描，ef 覆盖索引的搜索宽度
    const bool exact = request_body.value("exact", false);
    const size_t ef = request_body.value("ef", static_cast<size_t>(0));

    const auto started = std::chrono::steady_clock::now();
    const std::vector<std::pair<std::string, float>> hits =
        kv_->vectorSearchScored(query, top_k, ef, exact);
    const double latency_us = std::chrono::duration<double, std::micro>(
                                  std::chrono::steady_clock::now() - started)
                                  .count();

    // results 保持「key 字符串数组」以兼容既有客户端；scores 是它的平行数组
    json results_json = json::array();
    json scores_json = json::array();
    for (const auto &hit : hits) {
      results_json.push_back(hit.first);
      scores_json.push_back(hit.second);
    }

    const bool approximate = !exact && kv_->annMatchesDimension(query.size());
    send_success(res,
                 {{"success", true},
                  {"query_dimension", query.size()},
                  {"top_k", top_k},
                  {"results_count", hits.size()},
                  {"results", results_json},
                  {"scores", scores_json},
                  {"search_mode", approximate ? "ann" : "brute"},
                  {"latency_us", latency_us}});
  } catch (const json::exception &e) {
    send_error(res, 400, std::string("JSON 解析错误：") + e.what());
  } catch (const std::exception &e) {
    send_error(res, 500, std::string("内部错误：") + e.what());
  }
}

void HttpServer::handle_vector_get(const httplib::Request &req, httplib::Response &res) {
  try {
    if (!req.has_param("key")) {
      send_error(res, 400, "缺少必填查询参数：key");
      return;
    }

    std::string key = req.get_param_value("key");

    // 调用 MinKV 向量读取接口
    auto embedding = kv_->vectorGet(key);

    if (embedding.empty()) {
      send_error(res, 404, "向量不存在");
      return;
    }

    json response = {{"success", true},
                     {"key", key},
                     {"embedding", embedding},
                     {"dimension", embedding.size()}};

    send_success(res, response);
  } catch (const std::exception &e) {
    send_error(res, 500, std::string("内部错误：") + e.what());
  }
}

void HttpServer::handle_vector_delete(const httplib::Request &req,
                                      httplib::Response &res) {
  try {
    if (!req.has_param("key")) {
      send_error(res, 400, "缺少必填查询参数：key");
      return;
    }

    std::string key = req.get_param_value("key");

    // 向量底层存储为 KV，调用 remove 即可删除
    bool success = kv_->remove(key);

    if (success) {
      send_success(res, {{"success", true}, {"message", "向量删除成功"}, {"key", key}});
    } else {
      send_error(res, 404, "向量不存在");
    }
  } catch (const std::exception &e) {
    send_error(res, 500, std::string("内部错误：") + e.what());
  }
}

// ---- 辅助方法 ----

DistanceMetric HttpServer::parse_metric(const std::string &metric_str) {
  if (metric_str == "cosine") {
    return DistanceMetric::COSINE; // 余弦相似度，预留待实现
  } else if (metric_str == "euclidean" || metric_str == "l2") {
    return DistanceMetric::L2; // 欧氏距离平方（当前唯一实现）
  } else if (metric_str == "dot_product" || metric_str == "dot") {
    return DistanceMetric::DOT_PRODUCT; // 点积，预留待实现
  } else {
    return DistanceMetric::L2; // 未识别的度量名称，降级为 L2
  }
}

void HttpServer::send_error(httplib::Response &res,
                            int status_code,
                            const std::string &message) {
  send_json_error(res, status_code, message);
}

void HttpServer::send_success(httplib::Response &res, const json &data) {
  send_json_success(res, data);
}

// ---- 图接口处理器（委托给共享的 graph_http_handlers） ----

void HttpServer::handle_graph_add_node(const httplib::Request &req,
                                       httplib::Response &res) {
  if (!graph_store_) {
    send_error(res, 404, "graph store is not configured");
    return;
  }
  handle_graph_add_node_request(*graph_store_, req, res);
}

void HttpServer::handle_graph_add_edge(const httplib::Request &req,
                                       httplib::Response &res) {
  if (!graph_store_) {
    send_error(res, 404, "graph store is not configured");
    return;
  }
  handle_graph_add_edge_request(*graph_store_, req, res);
}

void HttpServer::handle_graph_rag_query(const httplib::Request &req,
                                        httplib::Response &res) {
  if (!graph_store_) {
    send_error(res, 404, "graph store is not configured");
    return;
  }
  handle_graph_rag_query_request(*graph_store_, req, res);
}

} // namespace server
} // namespace minkv
