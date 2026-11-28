cmake_minimum_required(VERSION 3.20)
project(QueueForge VERSION 1.0.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

if(WIN32)
    set(NET_LIBS ws2_32)
else()
    find_package(Threads REQUIRED)
    set(NET_LIBS Threads::Threads)
endif()

include_directories(
    ${CMAKE_SOURCE_DIR}/shared-protocol/include
    ${CMAKE_SOURCE_DIR}/broker-core/include
    ${CMAKE_SOURCE_DIR}/producer-sdk/include
    ${CMAKE_SOURCE_DIR}/consumer-sdk/include
    ${CMAKE_SOURCE_DIR}/management-api/include
)

file(GLOB_RECURSE PROTOCOL_SRC "shared-protocol/src/*.cpp")
file(GLOB_RECURSE BROKER_SRC "broker-core/src/*.cpp")
list(FILTER BROKER_SRC EXCLUDE REGEX ".*broker_main\\.cpp$")
file(GLOB_RECURSE PRODUCER_SRC "producer-sdk/src/*.cpp")
file(GLOB_RECURSE CONSUMER_SRC "consumer-sdk/src/*.cpp")
file(GLOB_RECURSE MGMT_SRC "management-api/src/*.cpp")

add_library(queueforge_core STATIC
    ${PROTOCOL_SRC}
    ${BROKER_SRC}
    ${PRODUCER_SRC}
    ${CONSUMER_SRC}
    ${MGMT_SRC}
)
target_link_libraries(queueforge_core PUBLIC ${NET_LIBS})

add_executable(queueforge_broker broker-core/src/broker_main.cpp)
target_link_libraries(queueforge_broker PRIVATE queueforge_core)

add_executable(queueforge_ecommerce_demo examples/ecommerce_order_demo.cpp)
target_link_libraries(queueforge_ecommerce_demo PRIVATE queueforge_core)

add_executable(queueforge_benchmark benchmarks/benchmark_runner.cpp)
target_link_libraries(queueforge_benchmark PRIVATE queueforge_core)

enable_testing()
add_executable(queueforge_tests tests/test_main.cpp)
target_link_libraries(queueforge_tests PRIVATE queueforge_core)
add_test(NAME QueueForgeUnitAndIntegrationTests COMMAND queueforge_tests)
