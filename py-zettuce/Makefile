PYTHON       ?= python3
CC           ?= gcc
PY_INCLUDES  := $(shell $(PYTHON)-config --includes)
EXT_SUFFIX   := $(shell $(PYTHON)-config --extension-suffix)
NATIVE_DIR   := ../zettuce-c
NATIVE_LIB   := $(NATIVE_DIR)/build/libvalkey_rdma_ffm.so
PKG_DIR      := zettuce
TARGET_SO    := $(PKG_DIR)/_zettuce_ext$(EXT_SUFFIX)

CFLAGS := -std=c11 -O3 -Wall -Wextra -Werror -fPIC $(PY_INCLUDES) -I$(NATIVE_DIR)/include
LDFLAGS := -shared -L$(PKG_DIR) -Wl,-rpath,'$$ORIGIN' -lvalkey_rdma_ffm

.PHONY: all clean test

all: $(TARGET_SO)

$(NATIVE_LIB):
	$(MAKE) -C $(NATIVE_DIR)

$(PKG_DIR)/libvalkey_rdma_ffm.so: $(NATIVE_LIB)
	mkdir -p $(PKG_DIR)
	cp $(NATIVE_LIB) $@

$(TARGET_SO): csrc/_zettuce_ext.c $(PKG_DIR)/libvalkey_rdma_ffm.so
	$(CC) $(CFLAGS) -o $@ csrc/_zettuce_ext.c $(LDFLAGS)

test: all
	$(PYTHON) -m unittest discover -s tests -v

clean:
	rm -f $(PKG_DIR)/_zettuce_ext*.so $(PKG_DIR)/libvalkey_rdma_ffm.so
	rm -rf build dist *.egg-info
