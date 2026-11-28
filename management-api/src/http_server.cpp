#include "queueforge/management/http_server.hpp"

#include <algorithm>
#include <sstream>
#include <string>

namespace queueforge::management {

HttpManagementServer::HttpManagementServer(int port, broker::BrokerNode& broker)
    : port_(port), broker_(broker) {}

HttpManagementServer::~HttpManagementServer() {
    stop();
}

bool HttpManagementServer::start() {
    listen_sock_ = net::listen_tcp(port_, 64);
    if (listen_sock_ == INVALID_SOCK) return false;
    running_.store(true);
    accept_thread_ = std::thread(&HttpManagementServer::accept_loop, this);
    return true;
}

void HttpManagementServer::stop() {
    if (running_.exchange(false)) {
        if (listen_sock_ != INVALID_SOCK) {
#ifdef _WIN32
            ::shutdown(listen_sock_, SD_BOTH);
#else
            ::shutdown(listen_sock_, SHUT_RDWR);
#endif
            net::close_socket(listen_sock_);
            listen_sock_ = INVALID_SOCK;
        }
        if (accept_thread_.joinable()) {
            accept_thread_.join();
        }
    }
}

void HttpManagementServer::accept_loop() {
    while (running_.load()) {
        socket_t client = ::accept(listen_sock_, nullptr, nullptr);
        if (client == INVALID_SOCK) continue;
        std::thread([this, client]() { handle_http(client); }).detach();
    }
}

void HttpManagementServer::handle_http(socket_t client_sock) {
    char buf[4096];
    int n = ::recv(client_sock, buf, sizeof(buf) - 1, 0);
    if (n <= 0) {
        net::close_socket(client_sock);
        return;
    }
    buf[n] = '\0';
    std::istringstream req(buf);
    std::string method, path;
    req >> method >> path;

    if (method == "OPTIONS") {
        send_http(client_sock, 204, "text/plain", "");
    } else if (method == "GET" && path == "/api/overview") {
        send_http(client_sock, 200, "application/json", broker_.metrics_snapshot().to_json());
    } else if (method == "GET" && path == "/api/topics") {
        auto topics = broker_.topic_manager().all_topics();
        std::ostringstream oss;
        oss << "[";
        for (size_t i = 0; i < topics.size(); ++i) {
            if (i > 0) oss << ",";
            oss << "{\"name\":\"" << topics[i]->name() << "\","
                << "\"partitions\":" << topics[i]->partition_count() << ","
                << "\"messages\":" << topics[i]->total_messages() << "}";
        }
        oss << "]";
        send_http(client_sock, 200, "application/json", oss.str());
    } else if (method == "POST" && path.rfind("/api/topics", 0) == 0) {
        std::string name = "default.topic";
        int partitions = 3;
        auto qpos = path.find("name=");
        if (qpos != std::string::npos) {
            auto end = path.find('&', qpos);
            name = path.substr(qpos + 5, end == std::string::npos ? std::string::npos : end - (qpos + 5));
        }
        auto ppos = path.find("partitions=");
        if (ppos != std::string::npos) {
            partitions = std::max(1, std::stoi(path.substr(ppos + 11)));
        }
        broker_.topic_manager().create_or_get_topic(name, partitions, 1);
        send_http(client_sock, 201, "application/json",
                  "{\"status\":\"created\",\"topic\":\"" + name + "\"}");
    } else if (method == "GET" && path == "/metrics") {
        auto s = broker_.metrics_snapshot();
        std::ostringstream oss;
        oss << "# HELP queueforge_messages_produced_total Total produced messages\n"
            << "# TYPE queueforge_messages_produced_total counter\n"
            << "queueforge_messages_produced_total " << s.total_produced << "\n"
            << "queueforge_messages_consumed_total " << s.total_consumed << "\n"
            << "queueforge_messages_acked_total " << s.total_acked << "\n"
            << "queueforge_messages_nacked_total " << s.total_nacked << "\n"
            << "queueforge_messages_dlq_total " << s.total_dlq << "\n"
            << "queueforge_active_connections " << s.active_connections << "\n";
        send_http(client_sock, 200, "text/plain; version=0.0.4", oss.str());
    } else {
        send_http(client_sock, 404, "application/json", "{\"error\":\"Not Found\"}");
    }
    net::close_socket(client_sock);
}

void HttpManagementServer::send_http(socket_t sock, int status,
                                     const std::string& content_type, const std::string& body) {
    std::string status_text = (status == 200) ? "OK" : (status == 201) ? "Created" :
                              (status == 204) ? "No Content" : "Not Found";
    std::ostringstream oss;
    oss << "HTTP/1.1 " << status << " " << status_text << "\r\n"
        << "Content-Type: " << content_type << "\r\n"
        << "Access-Control-Allow-Origin: *\r\n"
        << "Access-Control-Allow-Methods: GET, POST, OPTIONS\r\n"
        << "Content-Length: " << body.size() << "\r\n"
        << "Connection: close\r\n\r\n"
        << body;
    std::string raw = oss.str();
    net::send_all(sock, raw.data(), raw.size());
}

} // namespace queueforge::management
