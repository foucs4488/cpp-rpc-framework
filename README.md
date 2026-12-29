# C++17 分布式 RPC 框架

[![Linux 集成测试](https://github.com/foucs4488/cpp-rpc-framework/actions/workflows/test.yml/badge.svg)](https://github.com/foucs4488/cpp-rpc-framework/actions/workflows/test.yml)

一个可在 Linux 上运行的 RPC 练习项目。调用方传入方法名和 Protobuf 参数，框架负责发现实例、编码请求、收发 TCP 报文和校验响应。演示程序包含加法、减法和延迟返回三个方法。

参考 [Gooddbird/tinyrpc](https://github.com/Gooddbird/tinyrpc) 的 Protobuf 远程调用与服务分发设计。上游采用 [Apache-2.0](https://github.com/Gooddbird/tinyrpc/blob/main/LICENSE)。这里独立编写了短连接客户端、简化的消息格式和方法路由，并用 ZooKeeper 实现多实例注册与发现。协议不兼容 TinyPB。

## 快速运行

以下命令适用于 Ubuntu 24.04。准备一个可访问的 ZooKeeper 实例，默认地址为 `127.0.0.1:2181`。若本地已安装 Docker，可在单独的终端启动临时实例，按 Ctrl+C 停止。

~~~sh
docker run --rm -p 127.0.0.1:2181:2181 zookeeper:3.9
~~~

在仓库根目录安装构建依赖并编译。测试使用 Python 3.10 以上版本的标准库。

~~~sh
sudo apt-get update
sudo apt-get install -y cmake g++ libprotobuf-dev protobuf-compiler libzookeeper-mt-dev python3
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --parallel 2
ctest --test-dir build -V --output-on-failure
~~~

## 两个实例轮流处理请求

分别打开两个终端，各运行一行。看到 `READY` 后，进程已经开始监听并注册了自己的地址。

~~~sh
./build/rpc_server 9101 node_a
./build/rpc_server 9102 node_b
~~~

在第三个终端执行以下命令。客户端参数依次为方法名、两个整数、调用次数和超时毫秒数，最后两个可省略。

~~~sh
./build/rpc_client add 2 3 4
~~~

预期输出如下。

~~~text
node_a 5
node_b 5
node_a 5
node_b 5
~~~

在第二个终端按 Ctrl+C，等服务退出后再次运行命令。四次调用应都返回 `node_a 5`。可以继续验证有符号参数和超时路径。

~~~sh
./build/rpc_client sub -7 5
./build/rpc_client delay 500 7 1 80
~~~

第一条命令返回 `node_a -12`。第二条命令让服务等待 500 毫秒，而客户端只等 80 毫秒，预期返回 `RPC timeout` 且退出码为 1。

## 调用过程

1. 服务端先监听，再在持久目录下创建 `IPv4:端口` 临时子节点。收到 SIGTERM 或 SIGINT 时停止接收新连接、关闭注册会话，输出 `DRAINING` 后等待正在处理的请求完成。异常断开时由 ZooKeeper 在会话过期后移除节点。
2. 每次调用重新读取子节点，按地址和端口排序，使用当前 `Channel` 内的调用序号轮询。不同进程各自计数。
3. 每帧由 4 字节大端长度和 Protobuf 消息组成，正文最大 1 MiB。循环处理部分读写，同一连接支持连续请求。客户端每次调用建立一条短连接。
4. 四个工作线程共享监听套接字。每个线程依次处理该连接上的请求，根据方法名调用注册的函数。响应携带请求编号、实例名、结果或错误信息。
5. 客户端使用非阻塞套接字和 `poll`。连接、发送和接收共用一个截止时间，ZooKeeper 查找时间单独计算。超时后不自动重试，也不会取消已经开始执行的服务端操作。

增加方法时，可在 [rpc.proto](rpc.proto) 定义请求和结果类型，在 [demo/server.cpp](demo/server.cpp) 用 `Router::bind` 注册处理函数。调用方式见 [demo/client.cpp](demo/client.cpp)，框架接口见 [include/rpc.hpp](include/rpc.hpp)。

## 集成测试

[测试脚本](tests/integration.py) 使用独立的随机服务目录，启动两个真实服务进程，自动分配本机端口并在结束时关闭服务。CTest 执行一个套件，内部包含 8 项用例。

| 用例 | 核对内容 |
| --- | --- |
| 双实例轮询 | 6 次调用严格交替，两个实例分别返回 3 次 |
| 有符号参数 | 负数减法结果正确 |
| 未知方法 | 返回明确的业务错误 |
| 超时 | 80 毫秒时限触发客户端超时 |
| 拆包与粘包 | 分段发送长度及正文，将首帧末尾与第二帧合并发送，校验两条响应 |
| 非法帧 | 对超大长度和损坏的 Protobuf 关闭对应连接，随后仍可正常调用 |
| 并发正确性 | 4 个客户端进程各执行 25 次，检查全部 100 次结果和各进程的轮询顺序 |
| 实例下线 | 在 node_b 执行 3 秒延迟请求时触发下线，检查新客户端连续 4 次都调用 node_a，原请求仍收到 node_b 的完整响应 |

## 配置与边界

- `RPC_ZK` 指定 ZooKeeper 地址。`RPC_NAMESPACE` 默认为 `cpp_rpc_calculator`，同一组调用方与服务提供方使用相同名称。
- `RPC_IP` 默认为 `127.0.0.1`。跨机器演示时，服务端填写本机可达的内网 IPv4 地址。只在隔离的可信开发环境中运行，示例使用开放的 ZooKeeper ACL，未配置 TLS 和身份认证。
- 服务端每帧接收和发送分别有 3 秒时限。一个长连接会占用一个工作线程。调用方每线程使用独立的 Channel。
- 服务目录是持久节点。停止实例只会移除临时节点。注册会话过期后服务退出，需重启服务才能重新注册。

