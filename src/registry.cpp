#include "registry.hpp"
#include <algorithm>
#include <arpa/inet.h>
#include <charconv>
#include <chrono>
#include <cstdlib>
#include <stdexcept>
#include <thread>

namespace rpc {
using namespace std::chrono_literals;
namespace {
void watcher(zhandle_t*, int, int, const char*, void*) {}

void check(int code, const std::string& operation) {
    if (code != ZOK) throw std::runtime_error(operation + ": " + zerror(code));
}
} // namespace

Registry::Registry() {
    const char* ns = std::getenv("RPC_NAMESPACE");
    std::string name = ns ? ns : "cpp_rpc_calculator";
    if (name.empty() || name.size() > 80 ||
        name.find_first_not_of("0123456789_abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ-")
           != std::string::npos)
        throw std::invalid_argument("invalid RPC_NAMESPACE");
    root_ = "/" + name;

    const char* hosts = std::getenv("RPC_ZK");
    zoo_set_debug_level(ZOO_LOG_LEVEL_ERROR);
    handle_.reset(zookeeper_init(hosts ? hosts : "127.0.0.1:2181", watcher,
                                 5000, nullptr, nullptr, 0));
    if (!handle_) throw std::runtime_error("ZooKeeper initialization failed");
    const auto end = std::chrono::steady_clock::now() + 10s;
    while (zoo_state(handle_.get()) != ZOO_CONNECTED_STATE) {
        if (expired() || std::chrono::steady_clock::now() >= end)
            throw std::runtime_error("ZooKeeper connection timeout");
        std::this_thread::sleep_for(30ms);
    }
}

bool Registry::expired() const {
    const int state = zoo_state(handle_.get());
    return state == ZOO_EXPIRED_SESSION_STATE || state == ZOO_AUTH_FAILED_STATE;
}

void Registry::publish(const Endpoint& ep) {
    // 一个服务对应一个持久目录，地址子节点绑定到当前会话。
    int code = zoo_create(handle_.get(), root_.c_str(), "", 0,
                          &ZOO_OPEN_ACL_UNSAFE, ZOO_PERSISTENT, nullptr, 0);
    if (code != ZNODEEXISTS) check(code, "create service");
    const auto path = root_ + "/" + ep.ip + ":" + std::to_string(ep.port);
    check(zoo_create(handle_.get(), path.c_str(), "", 0, &ZOO_OPEN_ACL_UNSAFE,
                     ZOO_EPHEMERAL, nullptr, 0), "register endpoint");
}

std::vector<Endpoint> Registry::discover() {
    struct Names {
        String_vector entries{};
        ~Names() { deallocate_String_vector(&entries); }
    } nodes;
    check(zoo_get_children(handle_.get(), root_.c_str(), 0, &nodes.entries), "discover service");
    std::vector<Endpoint> endpoints;
    for (int i = 0; i < nodes.entries.count; ++i) {
        const std::string addr(nodes.entries.data[i]);
        const auto colon = addr.find(':');
        if (colon == std::string::npos) continue;
        const auto ip = addr.substr(0, colon);
        in_addr parsed{};
        if (inet_pton(AF_INET, ip.c_str(), &parsed) != 1) continue;
        std::uint16_t port{};
        const auto end = addr.data() + addr.size();
        const auto r = std::from_chars(addr.data() + colon + 1, end, port);
        if (r.ec == std::errc{} && r.ptr == end && port != 0)
            endpoints.push_back({ip, port});
    }
    // ZooKeeper 不保证子节点顺序，先排序才能稳定轮询。
    std::sort(endpoints.begin(), endpoints.end(), [](const Endpoint& a, const Endpoint& b) {
        return a.ip == b.ip ? a.port < b.port : a.ip < b.ip;
    });
    if (endpoints.empty()) throw std::runtime_error("no available endpoints");
    return endpoints;
}
} // namespace rpc

