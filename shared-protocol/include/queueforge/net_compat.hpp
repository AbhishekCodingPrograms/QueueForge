#pragma once

#ifdef _WIN32
  #ifndef WIN32_LEAN_AND_MEAN
    #define WIN32_LEAN_AND_MEAN
  #endif
  #include <winsock2.h>
  #include <ws2tcpip.h>
  using socket_t = SOCKET;
  constexpr socket_t INVALID_SOCK = INVALID_SOCKET;
#else
  #include <arpa/inet.h>
  #include <netdb.h>
  #include <netinet/in.h>
  #include <netinet/tcp.h>
  #include <sys/socket.h>
  #include <unistd.h>
  using socket_t = int;
  constexpr socket_t INVALID_SOCK = -1;
#endif

#include <string>

namespace queueforge::net {

void init_networking();
void close_socket(socket_t sock);
bool send_all(socket_t sock, const void* data, size_t len);
bool recv_all(socket_t sock, void* data, size_t len);
socket_t connect_tcp(const std::string& host, int port, int timeout_ms = 2000);
socket_t listen_tcp(int port, int backlog = 128);
void set_nodelay(socket_t sock);

} // namespace queueforge::net
