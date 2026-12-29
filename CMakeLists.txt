cmake_minimum_required(VERSION 3.16)
project(cpp_rpc_framework LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

find_package(Protobuf REQUIRED)
find_package(Threads REQUIRED)
find_path(ZK_INCLUDE zookeeper/zookeeper.h)
find_library(ZK_LIB zookeeper_mt)
if(NOT ZK_INCLUDE OR NOT ZK_LIB)
    message(FATAL_ERROR "ZooKeeper C client missing. Install libzookeeper-mt-dev.")
endif()

protobuf_generate_cpp(PROTO_SRC PROTO_HDR rpc.proto)
add_library(rpc STATIC src/rpc.cpp src/registry.cpp ${PROTO_SRC} ${PROTO_HDR})
target_include_directories(rpc PUBLIC include "${CMAKE_CURRENT_BINARY_DIR}" PRIVATE "${ZK_INCLUDE}")
target_compile_definitions(rpc PRIVATE THREADED)
target_compile_options(rpc PRIVATE -Wall -Wextra)
target_link_libraries(rpc PUBLIC protobuf::libprotobuf PRIVATE "${ZK_LIB}" Threads::Threads)
foreach(app server client)
    add_executable(rpc_${app} demo/${app}.cpp)
    target_link_libraries(rpc_${app} PRIVATE rpc)
endforeach()

include(CTest)
if(BUILD_TESTING)
    find_package(Python3 3.10 COMPONENTS Interpreter REQUIRED)
    add_test(NAME rpc_integration COMMAND "${Python3_EXECUTABLE}"
        "${CMAKE_CURRENT_SOURCE_DIR}/tests/integration.py"
        "$<TARGET_FILE:rpc_server>" "$<TARGET_FILE:rpc_client>")
    set_tests_properties(rpc_integration PROPERTIES TIMEOUT 90)
endif()

