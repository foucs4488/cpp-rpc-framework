#include "rpc.hpp"
#include "registry.hpp"
#include "rpc.pb.h"
#include <arpa/inet.h>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstdlib>
#include <iostream>
#include <poll.h>
#include <sys/socket.h>
#include <system_error>
#include <thread>
#include <unistd.h>
#include <vector>
#include <atomic>

namespace rpc {
using namespace std::chrono_literals;
namespace {
using Clock = std::chrono::steady_clock;
using Deadline = Clock::time_point;
constexpr std::uint32_t max_frame = 1024 * 1024;
std::atomic<bool> stopping{false};
static_assert(std::atomic<bool>::is_always_lock_free);
void stop(int) { stopping.store(true); }

struct Socket {
    explicit Socket(int value) : fd(value) {
        if (fd < 0) throw std::system_error(errno, std::generic_category(), "socket");
    }
    Socket() : Socket(::socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0)) {}
    ~Socket() { ::close(fd); }
    Socket(const Socket&) = delete;
    Socket& operator=(const Socket&) = delete;
    int fd;
};

sockaddr_in address(const Endpoint& ep) {
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(ep.port);
    if (inet_pton(AF_INET, ep.ip.c_str(), &addr.sin_addr) != 1)
        throw std::invalid_argument("invalid IPv4 address");
    return addr;
}

void wait_for(int fd, short events, Deadline end) {
    pollfd p{fd, events, 0};
    for (;;) {
        const auto left = std::chrono::ceil<Millis>(end - Clock::now()).count();
        if (left <= 0) throw std::runtime_error("RPC timeout");
        int rc = ::poll(&p, 1, static_cast<int>(left));
        if (rc > 0) return;
        if (rc == 0) throw std::runtime_error("RPC timeout");
        if (errno != EINTR) throw std::system_error(errno, std::generic_category(), "poll");
    }
}

void connect_to(int fd, const Endpoint& ep, Deadline end) {
    auto addr = address(ep);
    if (::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) == 0) return;
    if (errno != EINPROGRESS) throw std::system_error(errno, std::generic_category(), "connect");
    wait_for(fd, POLLOUT, end);
    int err = 0;
    socklen_t size = sizeof(err);
    if (::getsockopt(fd, SOL_SOCKET, SO_ERROR, &err, &size) != 0) err = errno;
    if (err) throw std::system_error(err, std::generic_category(), "connect");
}

// 部分读写沿用同一个截止时间，避免慢速分片反复刷新超时。
void transfer(int fd, char* data, size_t count, bool write, Deadline end) {
    while (count) {
        wait_for(fd, write ? POLLOUT : POLLIN, end);
        ssize_t n = write ? ::send(fd, data, count, MSG_NOSIGNAL) : ::recv(fd, data, count, 0);
        if (n < 0 && (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK)) continue;
        if (n < 0) throw std::system_error(errno, std::generic_category(), "socket I/O");
        if (!n) throw std::runtime_error("connection closed");
        data += n;
        count -= static_cast<size_t>(n);
    }
}

void send_frame(int fd, std::string body, Deadline end) {
    if (body.empty() || body.size() > max_frame) throw std::runtime_error("invalid frame size");
    std::uint32_t size = htonl(static_cast<std::uint32_t>(body.size()));
    transfer(fd, reinterpret_cast<char*>(&size), sizeof(size), true, end);
    transfer(fd, body.data(), body.size(), true, end);
}

std::string receive_frame(int fd, Deadline end) {
    std::uint32_t size;
    transfer(fd, reinterpret_cast<char*>(&size), sizeof(size), false, end);
    size = ntohl(size);
    if (!size || size > max_frame) throw std::runtime_error("invalid frame size");
    std::string body(size, '\0');
    transfer(fd, body.data(), body.size(), false, end);
    return body;
}

void handle_connection(int fd, const Router& router, const std::string& instance) {
    while (!stopping.load()) {
        wire::Request request;
        if (!request.ParseFromString(receive_frame(fd, Clock::now() + 3s)) ||
            !request.id() || request.method().empty()) return;
        wire::Response response;
        response.set_id(request.id());
        response.set_instance(instance);
        try {
            response.set_payload(router.dispatch(request.method(), request.payload()));
        } catch (const std::invalid_argument& e) {
            response.set_error(e.what());
        } catch (const std::exception&) {
            response.set_error("handler failed");
        }
        send_frame(fd, response.SerializeAsString(), Clock::now() + 3s);
    }
}
} // namespace

std::string Router::dispatch(const std::string& method, const std::string& args) const {
    const auto it = handlers_.find(method);
    if (it == handlers_.end()) throw std::invalid_argument("unknown method");
    return it->second(args);
}

void serve(const Router& router, const std::string& instance, std::uint16_t port) {
    stopping.store(false);
    std::signal(SIGTERM, stop);
    std::signal(SIGINT, stop);
    const char* host = std::getenv("RPC_IP");
    Endpoint ep{host ? host : "127.0.0.1", port};
    if (ep.ip == "0.0.0.0") throw std::invalid_argument("RPC_IP must identify one interface");
    Socket server;
    auto addr = address(ep);
    int reuse = 1;
    ::setsockopt(server.fd, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse));
    auto* sa = reinterpret_cast<sockaddr*>(&addr);
    socklen_t len = sizeof(addr);
    if (::bind(server.fd, sa, len) || ::listen(server.fd, 64) || ::getsockname(server.fd, sa, &len))
        throw std::system_error(errno, std::generic_category(), "listen");
    ep.port = ntohs(addr.sin_port);
    Registry registry;
    registry.publish(ep);
    std::vector<std::thread> workers;
    auto worker = [&] {
        pollfd p{server.fd, POLLIN, 0};
        while (!stopping.load()) {
            if (::poll(&p, 1, 100) <= 0) continue;
            if (stopping.load()) break;
            int fd = ::accept4(server.fd, nullptr, nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC);
            if (fd < 0) continue; // 其他工作线程可能已接走连接
            Socket client(fd);
            try {
                handle_connection(fd, router, instance);
            } catch (const std::exception&) {
                // 单连接异常、空闲超时或非法帧只关闭该连接。
            }
        }
    };
    auto drain = [&] {
        stopping.store(true);
        // 先撤下注册，再等在途请求完成。关闭句柄后不可再查询会话状态。
        const bool expired = registry.expired();
        ::shutdown(server.fd, SHUT_RDWR);
        registry.close();
        std::cout << "DRAINING" << std::endl;
        for (auto& t : workers) t.join();
        return expired;
    };
    try {
        for (int i = 0; i < 4; ++i) workers.emplace_back(worker);
        std::cout << "READY " << ep.port << std::endl;
        while (!stopping.load() && !registry.expired()) std::this_thread::sleep_for(50ms);
    } catch (...) {
        drain();
        throw;
    }
    if (drain()) throw std::runtime_error("ZooKeeper session expired");
}

struct Channel::State {
    Registry registry;
    std::uint64_t sequence = 0;
};

Channel::Channel() : state_(std::make_unique<State>()) {}
Channel::~Channel() = default;

std::string Channel::invoke(const std::string& method, const std::string& body, Millis timeout) {
    if (timeout <= Millis::zero() || timeout > 60s) throw std::invalid_argument("invalid timeout");
    auto nodes = state_->registry.discover();
    auto ep = nodes[state_->sequence % nodes.size()];
    wire::Request request;
    request.set_id(++state_->sequence);
    request.set_method(method);
    request.set_payload(body);
    auto end = Clock::now() + timeout;
    Socket conn;
    connect_to(conn.fd, ep, end);
    send_frame(conn.fd, request.SerializeAsString(), end);
    wire::Response response;
    if (!response.ParseFromString(receive_frame(conn.fd, end)) || response.id() != request.id())
        throw std::runtime_error("mismatched response");
    if (!response.error().empty()) throw std::runtime_error(response.error());
    instance_ = response.instance();
    return response.payload();
}
} // namespace rpc

