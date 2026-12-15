#pragma once

#include <memory>
#include <nlohmann/json.hpp>
#include <string>

#include "../graph/graph_store.h"
#include "httplib.h"

namespace minkv {
namespace server {

using json = nlohmann::json;

/**
 * @brief Shared HTTP JSON helpers and Graph-on-KV request handlers.
 *
 * Used by both `HttpServer` (full KV + Vector + Graph server, default port 8080)
 * and `graph_http_server` (lightweight Graph-only server, default port 8081)
 * so both entrypoints enforce identical request parsing, validation, status
 * codes, and response schemas for `/graph/*` and `/health`.
 *
 * Intentionally preserved entrypoint differences:
 * - Default listening port: `HttpServer` = 8080, `graph_http_server` = 8081.
 * - Endpoint surface: `HttpServer` also exposes `/kv/*` and `/vector/*` and
 *   registers `/graph/*` only when constructed with a non-null `GraphStore`;
 *   `graph_http_server` exposes only `/graph/*` and `/health`.
 * - `/health` `service` identifier: `"MinKV Vector Database"` in `HttpServer`
 *   vs `"MinKV Graph HTTP Server"` in `graph_http_server` (HTTP 200 and
 *   `{"status": "ok"}` are identical).
 */

constexpr const char *kHttpServerServiceName = "MinKV Vector Database";
constexpr const char *kGraphHttpServerServiceName = "MinKV Graph HTTP Server";

/// Sends HTTP 200 with `application/json` payload.
void send_json_success(httplib::Response &res, const json &data);

/// Sends `status_code` with `{"success": false, "error": message}`.
void send_json_error(httplib::Response &res, int status_code, const std::string &message);

/// Shared `GET /health` handler.
void handle_health_request(const httplib::Request &req,
                           httplib::Response &res,
                           const std::string &service_name);

/// Shared `POST /graph/add_node` handler.
void handle_graph_add_node_request(graph::GraphStore &graph_store,
                                   const httplib::Request &req,
                                   httplib::Response &res);

/// Shared `POST /graph/add_edge` handler.
void handle_graph_add_edge_request(graph::GraphStore &graph_store,
                                   const httplib::Request &req,
                                   httplib::Response &res);

/// Shared `POST /graph/rag_query` handler (supports single `query_embedding`
/// and batch `query_embeddings`).
void handle_graph_rag_query_request(graph::GraphStore &graph_store,
                                    const httplib::Request &req,
                                    httplib::Response &res);

/// Registers `/graph/add_node`, `/graph/add_edge`, and `/graph/rag_query`
/// on `server` when `graph_store` is non-null.
void register_graph_routes(httplib::Server &server,
                           const std::shared_ptr<graph::GraphStore> &graph_store);

/// Registers the full route table of the standalone `graph_http_server`
/// (`/graph/*` + `/health`) on `server`.
void register_graph_http_server_routes(
    httplib::Server &server, const std::shared_ptr<graph::GraphStore> &graph_store);

} // namespace server
} // namespace minkv
