CXX := g++
CXXFLAGS := -std=c++20 -O2 -Wall -Wextra -pthread \
	-Ishared-protocol/include \
	-Ibroker-core/include \
	-Iproducer-sdk/include \
	-Iconsumer-sdk/include \
	-Imanagement-api/include

ifeq ($(OS),Windows_NT)
	LDFLAGS := -lws2_32 -pthread
	EXE := .exe
else
	LDFLAGS := -pthread
	EXE :=
endif

BUILD_DIR := build

PROTOCOL_SRCS := $(wildcard shared-protocol/src/*.cpp)
BROKER_SRCS := $(filter-out broker-core/src/broker_main.cpp, $(wildcard broker-core/src/*.cpp))
PRODUCER_SRCS := $(wildcard producer-sdk/src/*.cpp)
CONSUMER_SRCS := $(wildcard consumer-sdk/src/*.cpp)
MGMT_SRCS := $(wildcard management-api/src/*.cpp)

CORE_SRCS := $(PROTOCOL_SRCS) $(BROKER_SRCS) $(PRODUCER_SRCS) $(CONSUMER_SRCS) $(MGMT_SRCS)

.PHONY: all clean test broker demo benchmark

all: $(BUILD_DIR)/queueforge_broker$(EXE) $(BUILD_DIR)/queueforge_tests$(EXE) $(BUILD_DIR)/queueforge_ecommerce_demo$(EXE) $(BUILD_DIR)/queueforge_benchmark$(EXE)

$(BUILD_DIR):
	mkdir -p $(BUILD_DIR)

$(BUILD_DIR)/queueforge_broker$(EXE): $(CORE_SRCS) broker-core/src/broker_main.cpp | $(BUILD_DIR)
	$(CXX) $(CXXFLAGS) $^ -o $@ $(LDFLAGS)

$(BUILD_DIR)/queueforge_tests$(EXE): $(CORE_SRCS) tests/test_main.cpp | $(BUILD_DIR)
	$(CXX) $(CXXFLAGS) $^ -o $@ $(LDFLAGS)

$(BUILD_DIR)/queueforge_ecommerce_demo$(EXE): $(CORE_SRCS) examples/ecommerce_order_demo.cpp | $(BUILD_DIR)
	$(CXX) $(CXXFLAGS) $^ -o $@ $(LDFLAGS)

$(BUILD_DIR)/queueforge_benchmark$(EXE): $(CORE_SRCS) benchmarks/benchmark_runner.cpp | $(BUILD_DIR)
	$(CXX) $(CXXFLAGS) $^ -o $@ $(LDFLAGS)

test: $(BUILD_DIR)/queueforge_tests$(EXE)
	./$(BUILD_DIR)/queueforge_tests$(EXE)

broker: $(BUILD_DIR)/queueforge_broker$(EXE)

demo: $(BUILD_DIR)/queueforge_ecommerce_demo$(EXE)
	./$(BUILD_DIR)/queueforge_ecommerce_demo$(EXE)

benchmark: $(BUILD_DIR)/queueforge_benchmark$(EXE)
	./$(BUILD_DIR)/queueforge_benchmark$(EXE)

clean:
	rm -rf $(BUILD_DIR) data
