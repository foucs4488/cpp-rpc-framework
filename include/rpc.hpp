#pragma once

#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <utility>

namespace rpc {
using Millis = std::chrono::milliseconds;

class Router {
public:
    using Handler = std::function<std::string(const std::string&)>;
    template<class In, class Out>
    void bind(std::string method, std::function<Out(const In&)> fn) {
        Handler handler = [fn = std::move(fn)](const std::string& raw) {
            In input;
            if (!input.ParseFromString(raw))
                throw std::invalid_argument("invalid payload");
            return fn(input).SerializeAsString();
        };
        if (method.empty() || !handlers_.emplace(method, std::move(handler)).second)
            throw std::invalid_argument("invalid or duplicate method");
    }
    std::string dispatch(const std::string& method, const std::string& args) const;
private:
    std::unordered_map<std::string, Handler> handlers_;
};

// Blocks until interrupted. Register methods before entering serve().
void serve(const Router& router, const std::string& instance, std::uint16_t port);

// Keep one channel per calling thread. No automatic retry for non-idempotent methods.
class Channel {
public:
    Channel();
    ~Channel();
    template<class Out, class In>
    Out call(const std::string& method, const In& input, Millis timeout = Millis(2000)) {
        auto data = invoke(method, input.SerializeAsString(), timeout);
        Out result;
        if (!result.ParseFromString(data)) throw std::runtime_error("invalid response payload");
        return result;
    }
    const std::string& instance() const { return instance_; }
private:
    struct State;
    std::unique_ptr<State> state_;
    std::string instance_;
    std::string invoke(const std::string&, const std::string&, Millis);
};
} // namespace rpc

