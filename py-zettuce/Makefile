PYTHON       ?= python3
CC           ?= gcc
PY_INCLUDES  := $(shell $(PYTHON)-config --includes)
EXT_SUFFIX   := $(shell $(PYTHON)-config --extension-suffix)
NATIVE_DIR   := ../zettuce-c
PKG_DIR      := zettuce
TARGET_SO    := $(PKG_DIR)/_zettuce_ext$(EXT_SUFFIX)

ENGINE_SRCS  := $(NATIVE_DIR)/src/valkey_rdma_ffm.c \
                $(NATIVE_DIR)/src/valkey_rdma_resp.c \
                $(NATIVE_DIR)/src/valkey_rdma_cluster.c \
                $(NATIVE_DIR)/src/valkey_rdma_pubsub.c

ENGINE_HDRS  := $(NATIVE_DIR)/src/valkey_rdma_internal.h \
                $(NATIVE_DIR)/include/zettuce.h \
                $(NATIVE_DIR)/include/valkey_rdma_ffm.h \
                $(NATIVE_DIR)/include/valkey_rdma_resp.h \
                $(NATIVE_DIR)/include/valkey_rdma_cluster.h \
                $(NATIVE_DIR)/include/valkey_rdma_pubsub.h \
                $(NATIVE_DIR)/include/rdma_cma_compat.h

CFLAGS := -std=c11 -O3 -Wall -Wextra -Werror -fPIC -fvisibility=hidden $(PY_INCLUDES) -I$(NATIVE_DIR)/include -I$(NATIVE_DIR)/src
LDFLAGS := -shared -ldl -lpthread

.PHONY: all clean test

all: $(TARGET_SO)

$(TARGET_SO): csrc/_zettuce_ext.c $(ENGINE_SRCS) $(ENGINE_HDRS)
	mkdir -p $(PKG_DIR)
	rm -f $(PKG_DIR)/libvalkey_rdma_ffm.so
	$(CC) $(CFLAGS) -o $@ csrc/_zettuce_ext.c $(ENGINE_SRCS) $(LDFLAGS)

test: all
	$(PYTHON) -m unittest discover -s tests -v

clean:
	rm -f $(PKG_DIR)/_zettuce_ext*.so $(PKG_DIR)/libvalkey_rdma_ffm.so
	rm -rf build dist *.egg-info vendor
