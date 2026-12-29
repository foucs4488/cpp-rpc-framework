#include "rpc.hpp"
#include "rpc.pb.h"
#include <charconv>
#include <iostream>
#include <string_view>

int number(std::string_view text) {
    int n{};
    const auto end = text.data() + text.size();
    auto result = std::from_chars(text.data(), end, n);
    if (result.ec != std::errc{} || result.ptr != end)
        throw std::invalid_argument("invalid integer");
    return n;
}

int main(int argc, char** argv) try {
    if (argc < 4 || argc > 6)
        throw std::invalid_argument("usage: rpc_client METHOD A B [COUNT] [TIMEOUT_MS]");
    wire::Operands args;
    args.set_a(number(argv[2]));
    args.set_b(number(argv[3]));
    int count = argc >= 5 ? number(argv[4]) : 1;
    if (count < 1 || count > 10000) throw std::invalid_argument("invalid count");
    rpc::Millis timeout(argc == 6 ? number(argv[5]) : 2000);
    rpc::Channel channel;
    for (int i = 0; i < count; ++i) {
        auto result = channel.call<wire::Result>(argv[1], args, timeout);
        std::cout << channel.instance() << ' ' << result.value() << std::endl;
    }
    return 0;
} catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 1;
}

