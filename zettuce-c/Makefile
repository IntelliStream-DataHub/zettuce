CC      ?= gcc
CFLAGS  := -std=c11 -O3 -Wall -Wextra -Werror -fPIC -Iinclude
LDFLAGS := -shared -ldl -lpthread

BUILD_DIR          := build
LIB_NAME           := libvalkey_rdma_ffm.so
ZETTUCE_LIB_NAME   := libzettuce.so
LIB_TARGET         := $(BUILD_DIR)/$(LIB_NAME)
ZETTUCE_LIB_TARGET := $(BUILD_DIR)/$(ZETTUCE_LIB_NAME)
JAVA_RES_DIR       := ../zettuce-java/src/main/resources/META-INF/native/linux-x86_64
MOCK_SERVER        := $(BUILD_DIR)/rdma_mock_valkey_server
C_BENCH            := $(BUILD_DIR)/rdma_c_bench
C_TESTS            := $(BUILD_DIR)/zettuce_c_tests

.PHONY: all tests check clean install-resource

all: $(LIB_TARGET) $(ZETTUCE_LIB_TARGET) install-resource

$(BUILD_DIR):
	mkdir -p $(BUILD_DIR)

LIB_SRCS := src/valkey_rdma_ffm.c src/valkey_rdma_resp.c src/valkey_rdma_cluster.c src/valkey_rdma_pubsub.c
LIB_HDRS := include/zettuce.h include/valkey_rdma_ffm.h include/valkey_rdma_resp.h include/valkey_rdma_cluster.h include/valkey_rdma_pubsub.h include/rdma_cma_compat.h

$(LIB_TARGET): $(LIB_SRCS) $(LIB_HDRS) | $(BUILD_DIR)
	$(CC) $(CFLAGS) -o $@ $(LIB_SRCS) $(LDFLAGS)

$(ZETTUCE_LIB_TARGET): $(LIB_TARGET)
	cp $(LIB_TARGET) $(ZETTUCE_LIB_TARGET)

install-resource: $(LIB_TARGET)
	mkdir -p $(JAVA_RES_DIR)
	cp $(LIB_TARGET) $(JAVA_RES_DIR)/$(LIB_NAME)

tests: $(LIB_TARGET) $(ZETTUCE_LIB_TARGET) $(MOCK_SERVER) $(C_BENCH) $(C_TESTS)

$(MOCK_SERVER): tests/rdma_mock_valkey_server.c include/rdma_cma_compat.h | $(BUILD_DIR)
	$(CC) -std=c11 -O3 -Wall -Wextra -Iinclude -o $@ tests/rdma_mock_valkey_server.c -ldl -lpthread

$(C_BENCH): tests/rdma_c_bench.c include/zettuce.h $(LIB_TARGET) | $(BUILD_DIR)
	$(CC) -std=c11 -O3 -Wall -Wextra -Iinclude -o $@ tests/rdma_c_bench.c -L$(BUILD_DIR) -Wl,-rpath,'$$ORIGIN' -lvalkey_rdma_ffm -ldl -lpthread

$(C_TESTS): tests/zettuce_c_tests.c include/zettuce.h $(LIB_TARGET) | $(BUILD_DIR)
	$(CC) -std=c11 -O3 -Wall -Wextra -Werror -Iinclude -o $@ tests/zettuce_c_tests.c -L$(BUILD_DIR) -Wl,-rpath,'$$ORIGIN' -lvalkey_rdma_ffm -ldl -lpthread

check: tests
	./$(C_TESTS)

clean:
	rm -rf $(BUILD_DIR)
