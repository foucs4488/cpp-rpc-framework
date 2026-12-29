#include "rpc.hpp"
#include "rpc.pb.h"
#include <charconv>
#include <iostream>
#include <string_view>
#include <thread>

int main(int argc, char** argv) try {
    if (argc != 3) throw std::invalid_argument("usage: rpc_server PORT INSTANCE_ID");
    std::string_view text(argv[1]);
    std::uint16_t port{};
    const auto end = text.data() + text.size();
    auto parsed = std::from_chars(text.data(), end, port);
    if (parsed.ec != std::errc{} || parsed.ptr != end || !*argv[2])
        throw std::invalid_argument("invalid port or instance");

    rpc::Router router;
    router.bind<wire::Operands, wire::Result>("add", [](const wire::Operands& args) {
        wire::Result out;
        out.set_value(static_cast<std::int64_t>(args.a()) + args.b());
        return out;
    });
    router.bind<wire::Operands, wire::Result>("sub", [](const wire::Operands& args) {
        wire::Result out;
        out.set_value(static_cast<std::int64_t>(args.a()) - args.b());
        return out;
    });
    router.bind<wire::Operands, wire::Result>("delay", [](const wire::Operands& args) {
        if (args.a() < 0 || args.a() > 3000) throw std::invalid_argument("delay out of range");
        std::cout << "DELAY " + std::to_string(args.a()) + "\n" << std::flush;
        std::this_thread::sleep_for(rpc::Millis(args.a()));
        wire::Result out;
        out.set_value(args.b());
        return out;
    });
    rpc::serve(router, argv[2], port);
    return 0;
} catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 1;
}

