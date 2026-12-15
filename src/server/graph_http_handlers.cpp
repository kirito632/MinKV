#include "graph_http_handlers.h"

#include <cmath>
#include <stdexcept>
#include <vector>

namespace minkv {
namespace server {

namespace {

bool parse_finite_embedding(const json &arr,
                            std::vector<float> &out,
                            std::string &error_msg) {
  if (!arr.is_array()) {
    error_msg = "embedding must be a JSON array of numbers";
    return false;
  }
  if (arr.empty()) {
    error_msg = "embedding must not be empty";
    return false;
  }
  out.clear();
  out.reserve(arr.size());
  for (const auto &elem : arr) {
    if (!elem.is_number()) {
      error_msg = "embedding elements must be numbers";
      return false;
    }
    const double val = elem.get<double>();
    if (!std::isfinite(val)) {
      error_msg = "embedding elements must be finite numbers";
      return false;
    }
    const float fval = static_cast<float>(val);
    if (!std::isfinite(fval)) {
      error_msg = "embedding element overflows float";
      return false;
    }
    out.push_back(fval);
  }
  return true;
}

bool parse_optional_properties_json(const json &body,
                                    std::string &out,
                                    std::string &error_msg) {
  if (!body.contains("properties_json") || body["properties_json"].is_null()) {
    out = "{}";
    return true;
  }
  if (!body["properties_json"].is_string()) {
    error_msg = "properties_json must be a string";
    return false;
  }
  out = body["properties_json"].get<std::string>();
  return true;
}

} // namespace

void send_json_success(httplib::Response &res, const json &data) {
  res.status = 200;
  res.set_content(data.dump(), "application/json");
}

void send_json_error(httplib::Response &res,
                     int status_code,
                     const std::string &message) {
  json response = {{"success", false}, {"error", message}};
  res.status = status_code;
  res.set_content(response.dump(), "application/json");
}

void handle_health_request(const httplib::Request &,
                           httplib::Response &res,
                           const std::string &service_name) {
  send_json_success(res, {{"status", "ok"}, {"service", service_name}});
}

void handle_graph_add_node_request(graph::GraphStore &graph_store,
                                   const httplib::Request &req,
                                   httplib::Response &res) {
  try {
    json body = json::parse(req.body);
    if (!body.is_object()) {
      send_json_error(res, 400, "request body must be a JSON object");
      return;
    }
    if (!body.contains("node_id") || !body["node_id"].is_string()) {
      send_json_error(res, 400, "missing or invalid required field: node_id");
      return;
    }

    graph::Node node;
    node.node_id = body["node_id"].get<std::string>();
    if (node.node_id.empty()) {
      send_json_error(res, 400, "node_id must not be empty");
      return;
    }

    std::string err;
    if (!parse_optional_properties_json(body, node.properties_json, err)) {
      send_json_error(res, 400, err);
      return;
    }

    // Validate optional embedding before mutating GraphStore so invalid input
    // never leaves a partial node without its embedding.
    bool has_embedding = false;
    std::vector<float> embedding;
    if (body.contains("embedding") && !body["embedding"].is_null()) {
      if (!parse_finite_embedding(body["embedding"], embedding, err)) {
        send_json_error(res, 400, err);
        return;
      }
      has_embedding = true;
    }

    graph_store.AddNode(node);
    if (has_embedding) {
      graph_store.SetNodeEmbedding(node.node_id, embedding);
    }

    send_json_success(res, {{"success", true}, {"node_id", node.node_id}});
  } catch (const json::exception &e) {
    send_json_error(res, 400, std::string("invalid JSON: ") + e.what());
  } catch (const std::invalid_argument &e) {
    send_json_error(res, 400, std::string("invalid argument: ") + e.what());
  } catch (const std::exception &e) {
    send_json_error(res, 500, std::string("internal error: ") + e.what());
  }
}

void handle_graph_add_edge_request(graph::GraphStore &graph_store,
                                   const httplib::Request &req,
                                   httplib::Response &res) {
  try {
    json body = json::parse(req.body);
    if (!body.is_object()) {
      send_json_error(res, 400, "request body must be a JSON object");
      return;
    }
    if (!body.contains("src_id") || !body["src_id"].is_string() ||
        !body.contains("dst_id") || !body["dst_id"].is_string() ||
        !body.contains("label") || !body["label"].is_string()) {
      send_json_error(res, 400, "missing or invalid required fields: src_id, dst_id, label");
      return;
    }

    graph::Edge edge;
    edge.src_id = body["src_id"].get<std::string>();
    edge.dst_id = body["dst_id"].get<std::string>();
    edge.label = body["label"].get<std::string>();
    if (edge.src_id.empty() || edge.dst_id.empty() || edge.label.empty()) {
      send_json_error(res, 400, "src_id, dst_id, and label must not be empty");
      return;
    }

    if (body.contains("weight") && !body["weight"].is_null()) {
      if (!body["weight"].is_number()) {
        send_json_error(res, 400, "weight must be a number");
        return;
      }
      const double w = body["weight"].get<double>();
      if (!std::isfinite(w) || !std::isfinite(static_cast<float>(w))) {
        send_json_error(res, 400, "weight must be a finite number");
        return;
      }
      edge.weight = static_cast<float>(w);
    } else {
      edge.weight = 1.0f;
    }

    std::string err;
    if (!parse_optional_properties_json(body, edge.properties_json, err)) {
      send_json_error(res, 400, err);
      return;
    }

    graph_store.AddEdge(edge);

    send_json_success(res,
                      {{"success", true},
                       {"src_id", edge.src_id},
                       {"dst_id", edge.dst_id},
                       {"label", edge.label}});
  } catch (const json::exception &e) {
    send_json_error(res, 400, std::string("invalid JSON: ") + e.what());
  } catch (const std::invalid_argument &e) {
    send_json_error(res, 400, std::string("invalid argument: ") + e.what());
  } catch (const std::exception &e) {
    send_json_error(res, 500, std::string("internal error: ") + e.what());
  }
}

void handle_graph_rag_query_request(graph::GraphStore &graph_store,
                                    const httplib::Request &req,
                                    httplib::Response &res) {
  try {
    json body = json::parse(req.body);
    if (!body.is_object()) {
      send_json_error(res, 400, "request body must be a JSON object");
      return;
    }

    int vector_top_k = 3;
    if (body.contains("vector_top_k") && !body["vector_top_k"].is_null()) {
      if (!body["vector_top_k"].is_number_integer()) {
        send_json_error(res, 400, "vector_top_k must be an integer");
        return;
      }
      vector_top_k = body["vector_top_k"].get<int>();
      if (vector_top_k <= 0) {
        send_json_error(res, 400, "vector_top_k must be > 0");
        return;
      }
    }

    int hop_depth = 2;
    if (body.contains("hop_depth") && !body["hop_depth"].is_null()) {
      if (!body["hop_depth"].is_number_integer()) {
        send_json_error(res, 400, "hop_depth must be an integer");
        return;
      }
      hop_depth = body["hop_depth"].get<int>();
      if (hop_depth < 0) {
        send_json_error(res, 400, "hop_depth must be >= 0");
        return;
      }
    }

    const bool has_single =
        body.contains("query_embedding") && !body["query_embedding"].is_null();
    const bool has_batch =
        body.contains("query_embeddings") && !body["query_embeddings"].is_null();

    if (has_single && has_batch) {
      send_json_error(res,
                      400,
                      "provide either query_embedding or query_embeddings, not both");
      return;
    }
    if (!has_single && !has_batch) {
      send_json_error(
          res, 400, "missing required field: query_embedding or query_embeddings");
      return;
    }

    std::vector<graph::Node> nodes;
    if (has_batch) {
      const auto &batch_json = body["query_embeddings"];
      if (!batch_json.is_array() || batch_json.empty()) {
        send_json_error(res, 400, "query_embeddings must be a non-empty array");
        return;
      }
      std::vector<std::vector<float>> query_embs;
      query_embs.reserve(batch_json.size());
      std::string err;
      for (const auto &item : batch_json) {
        std::vector<float> emb;
        if (!parse_finite_embedding(item, emb, err)) {
          send_json_error(res, 400, "invalid query_embeddings item: " + err);
          return;
        }
        query_embs.push_back(std::move(emb));
      }
      nodes = graph_store.GraphRAGQuery(query_embs, vector_top_k, hop_depth);
    } else {
      std::vector<float> query_emb;
      std::string err;
      if (!parse_finite_embedding(body["query_embedding"], query_emb, err)) {
        send_json_error(res, 400, "invalid query_embedding: " + err);
        return;
      }
      nodes = graph_store.GraphRAGQuery(query_emb, vector_top_k, hop_depth);
    }

    json nodes_json = json::array();
    for (const auto &n : nodes) {
      nodes_json.push_back(
          {{"node_id", n.node_id}, {"properties_json", n.properties_json}});
    }

    send_json_success(res,
                      {{"success", true},
                       {"node_count", nodes.size()},
                       {"vector_top_k", vector_top_k},
                       {"hop_depth", hop_depth},
                       {"nodes", nodes_json}});
  } catch (const json::exception &e) {
    send_json_error(res, 400, std::string("invalid JSON: ") + e.what());
  } catch (const std::invalid_argument &e) {
    send_json_error(res, 400, std::string("invalid argument: ") + e.what());
  } catch (const std::exception &e) {
    send_json_error(res, 500, std::string("internal error: ") + e.what());
  }
}

void register_graph_routes(httplib::Server &server,
                           const std::shared_ptr<graph::GraphStore> &graph_store) {
  if (!graph_store) {
    return;
  }
  server.Post("/graph/add_node",
              [graph_store](const httplib::Request &req, httplib::Response &res) {
                handle_graph_add_node_request(*graph_store, req, res);
              });
  server.Post("/graph/add_edge",
              [graph_store](const httplib::Request &req, httplib::Response &res) {
                handle_graph_add_edge_request(*graph_store, req, res);
              });
  server.Post("/graph/rag_query",
              [graph_store](const httplib::Request &req, httplib::Response &res) {
                handle_graph_rag_query_request(*graph_store, req, res);
              });
}

void register_graph_http_server_routes(
    httplib::Server &server, const std::shared_ptr<graph::GraphStore> &graph_store) {
  register_graph_routes(server, graph_store);
  server.Get("/health", [](const httplib::Request &req, httplib::Response &res) {
    handle_health_request(req, res, kGraphHttpServerServiceName);
  });
}

} // namespace server
} // namespace minkv
