CC      ?= gcc
CFLAGS  := -std=c11 -O3 -Wall -Wextra -Werror -fPIC -Iinclude
LDFLAGS := -shared -ldl -lpthread

BUILD_DIR          := build
LIB_NAME           := libvalkey_rdma_ffm.so
ZETTUCE_LIB_NAME   := libzettuce.so
LIB_TARGET         := $(BUILD_DIR)/$(LIB_NAME)
ZETTUCE_LIB_TARGET := $(BUILD_DIR)/$(ZETTUCE_LIB_NAME)
RAW_ARCH           := $(shell uname -m)
HOST_ARCH          := $(if $(filter arm64 aarch64,$(RAW_ARCH)),aarch64,$(if $(filter amd64 x86_64,$(RAW_ARCH)),x86_64,$(RAW_ARCH)))
ARCH               ?= $(HOST_ARCH)
JAVA_RES_BASE      := ../zettuce-java/src/main/resources/META-INF/native
JAVA_RES_DIR       := $(JAVA_RES_BASE)/linux-$(ARCH)
CROSS_AARCH64_CC   ?= aarch64-linux-gnu-gcc
AARCH64_BUILD_DIR  := $(BUILD_DIR)/aarch64
AARCH64_LIB_TARGET := $(AARCH64_BUILD_DIR)/$(LIB_NAME)
MOCK_SERVER        := $(BUILD_DIR)/rdma_mock_valkey_server
C_BENCH            := $(BUILD_DIR)/rdma_c_bench
C_TESTS            := $(BUILD_DIR)/zettuce_c_tests
FUZZ_RESP          := $(BUILD_DIR)/fuzz_resp_parser
STUB_CQ_TESTS      := $(BUILD_DIR)/test_rdma_stub_cq
FUZZ_STATEFUL      := $(BUILD_DIR)/fuzz_stateful_reader
ASAN_FLAGS         := -std=c11 -O1 -g -fno-omit-frame-pointer -fsanitize=address,undefined -fno-sanitize-recover=undefined -Wall -Wextra -Werror -fPIC -Iinclude

.PHONY: all tests check check-asan clean install-resource install-aarch64 all-arches

all: $(LIB_TARGET) $(ZETTUCE_LIB_TARGET) install-resource

$(BUILD_DIR):
	mkdir -p $(BUILD_DIR)

LIB_SRCS := src/valkey_rdma_ffm.c src/valkey_rdma_resp.c src/valkey_rdma_cluster.c src/valkey_rdma_pubsub.c
LIB_HDRS := include/zettuce.h include/valkey_rdma_ffm.h include/valkey_rdma_resp.h include/valkey_rdma_cluster.h include/valkey_rdma_pubsub.h include/rdma_cma_compat.h src/valkey_rdma_internal.h

$(LIB_TARGET): $(LIB_SRCS) $(LIB_HDRS) | $(BUILD_DIR)
	$(CC) $(CFLAGS) -o $@ $(LIB_SRCS) $(LDFLAGS)

$(ZETTUCE_LIB_TARGET): $(LIB_TARGET)
	cp $(LIB_TARGET) $(ZETTUCE_LIB_TARGET)

install-resource: $(LIB_TARGET)
	mkdir -p $(JAVA_RES_DIR)
	cp $(LIB_TARGET) $(JAVA_RES_DIR)/$(LIB_NAME)

$(AARCH64_BUILD_DIR):
	mkdir -p $(AARCH64_BUILD_DIR)

$(AARCH64_LIB_TARGET): $(LIB_SRCS) $(LIB_HDRS) | $(AARCH64_BUILD_DIR)
	$(CROSS_AARCH64_CC) $(CFLAGS) -o $@ $(LIB_SRCS) $(LDFLAGS)

install-aarch64: $(AARCH64_LIB_TARGET)
	mkdir -p $(JAVA_RES_BASE)/linux-aarch64
	cp $(AARCH64_LIB_TARGET) $(JAVA_RES_BASE)/linux-aarch64/$(LIB_NAME)

all-arches: all install-aarch64

tests: $(LIB_TARGET) $(ZETTUCE_LIB_TARGET) $(MOCK_SERVER) $(C_BENCH) $(C_TESTS) $(FUZZ_RESP) $(STUB_CQ_TESTS) $(FUZZ_STATEFUL)

$(MOCK_SERVER): tests/rdma_mock_valkey_server.c include/rdma_cma_compat.h | $(BUILD_DIR)
	$(CC) -std=c11 -O3 -Wall -Wextra -Iinclude -o $@ tests/rdma_mock_valkey_server.c -ldl -lpthread

$(C_BENCH): tests/rdma_c_bench.c include/zettuce.h $(LIB_TARGET) | $(BUILD_DIR)
	$(CC) -std=c11 -O3 -Wall -Wextra -Iinclude -o $@ tests/rdma_c_bench.c -L$(BUILD_DIR) -Wl,-rpath,'$$ORIGIN' -lvalkey_rdma_ffm -ldl -lpthread

$(C_TESTS): tests/zettuce_c_tests.c include/zettuce.h $(LIB_TARGET) | $(BUILD_DIR)
	$(CC) -std=c11 -O3 -Wall -Wextra -Werror -Iinclude -o $@ tests/zettuce_c_tests.c -L$(BUILD_DIR) -Wl,-rpath,'$$ORIGIN' -lvalkey_rdma_ffm -ldl -lpthread

$(FUZZ_RESP): tests/fuzz_resp_parser.c include/zettuce.h $(LIB_TARGET) | $(BUILD_DIR)
	$(CC) -std=c11 -O3 -Wall -Wextra -Werror -Iinclude -o $@ tests/fuzz_resp_parser.c -L$(BUILD_DIR) -Wl,-rpath,'$$ORIGIN' -lvalkey_rdma_ffm -ldl -lpthread

$(STUB_CQ_TESTS): tests/test_rdma_stub_cq.c tests/rdma_stub_harness.h src/valkey_rdma_ffm.c src/valkey_rdma_resp.c $(LIB_HDRS) | $(BUILD_DIR)
	$(CC) -std=c11 -O3 -Wall -Wextra -Werror -Iinclude -o $@ tests/test_rdma_stub_cq.c -ldl -lpthread

$(FUZZ_STATEFUL): tests/fuzz_stateful_reader.c tests/rdma_stub_harness.h src/valkey_rdma_ffm.c src/valkey_rdma_resp.c $(LIB_HDRS) | $(BUILD_DIR)
	$(CC) -std=c11 -O3 -Wall -Wextra -Werror -Iinclude -o $@ tests/fuzz_stateful_reader.c -ldl -lpthread

check: tests
	./$(FUZZ_RESP)
	./$(STUB_CQ_TESTS)
	./$(FUZZ_STATEFUL)
	./$(C_TESTS)

check-asan: $(MOCK_SERVER) | $(BUILD_DIR)
	$(CC) $(ASAN_FLAGS) -shared -o $(BUILD_DIR)/libvalkey_rdma_ffm_asan.so $(LIB_SRCS) -ldl -lpthread
	$(CC) $(ASAN_FLAGS) -o $(BUILD_DIR)/fuzz_resp_parser_asan tests/fuzz_resp_parser.c -L$(BUILD_DIR) -Wl,-rpath,'$$ORIGIN' -l:libvalkey_rdma_ffm_asan.so -ldl -lpthread
	$(CC) $(ASAN_FLAGS) -o $(BUILD_DIR)/zettuce_c_tests_asan tests/zettuce_c_tests.c -L$(BUILD_DIR) -Wl,-rpath,'$$ORIGIN' -l:libvalkey_rdma_ffm_asan.so -ldl -lpthread
	$(CC) $(ASAN_FLAGS) -o $(BUILD_DIR)/test_rdma_stub_cq_asan tests/test_rdma_stub_cq.c -ldl -lpthread
	$(CC) $(ASAN_FLAGS) -o $(BUILD_DIR)/fuzz_stateful_reader_asan tests/fuzz_stateful_reader.c -ldl -lpthread
	ASAN_OPTIONS=detect_leaks=1 ./$(BUILD_DIR)/fuzz_resp_parser_asan
	ASAN_OPTIONS=detect_leaks=1 ./$(BUILD_DIR)/test_rdma_stub_cq_asan
	ASAN_OPTIONS=detect_leaks=1 ./$(BUILD_DIR)/fuzz_stateful_reader_asan
	ASAN_OPTIONS=detect_leaks=1 ./$(BUILD_DIR)/zettuce_c_tests_asan

clean:
	rm -rf $(BUILD_DIR)
