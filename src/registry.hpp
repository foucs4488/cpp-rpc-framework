#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <vector>
#include <zookeeper/zookeeper.h>

namespace rpc {
struct Endpoint {
    std::string ip;
    std::uint16_t port;
};
class Registry {
public:
    Registry();
    void publish(const Endpoint& endpoint);
    std::vector<Endpoint> discover();
    bool expired() const;
    void close() noexcept { handle_.reset(); }
private:
    std::unique_ptr<zhandle_t, decltype(&zookeeper_close)> handle_{nullptr, zookeeper_close};
    std::string root_;
};
} // namespace rpc

