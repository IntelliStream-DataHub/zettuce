# Zettuce (Zero-Copy Lettuce) — Top-level build & test orchestrator

MVN    ?= mvn
CARGO  ?= cargo
PYTHON ?= python3
JAVA   ?= java
JAVA_VERSION := $(shell sed -n 's:.*<version>\([^<]*\)</version>.*:\1:p' zettuce-java/pom.xml | head -n 1)
$(if $(JAVA_VERSION),,$(error Failed to extract version from zettuce-java/pom.xml))
JAVA_JAR     := zettuce-java/target/zettuce-java-$(JAVA_VERSION).jar

.PHONY: all c java rust python test test-harness test-c test-java test-rust test-python test-jepsen test-packaging clean

all: c java rust python

c:
	$(MAKE) -C zettuce-c all tests

java: c
	$(MVN) -f zettuce-java/pom.xml package
	$(MVN) -B test-compile -pl zettuce-java,zettuce-observability,zettuce-spring,zettuce-micronaut

rust:
	$(CARGO) build --release --manifest-path zettuce-rs/Cargo.toml

python:
	$(MAKE) -C py-zettuce all

test: test-harness test-c test-java test-rust test-python test-jepsen

test-harness:
	$(PYTHON) -m unittest tests/test_fake_resp_server.py -v

test-c:
	$(MAKE) -C zettuce-c check

test-java: java
	$(PYTHON) scripts/gen_graalvm_metadata.py --check
	$(JAVA) --enable-native-access=ALL-UNNAMED \
		-cp $(JAVA_JAR):zettuce-java/target/test-classes \
		ai.intellistream.zettuce.ZettuceAccuracyTests
	$(JAVA) --enable-native-access=ALL-UNNAMED \
		-Dzettuce.disable.rdma=true \
		-cp $(JAVA_JAR):zettuce-java/target/test-classes \
		ai.intellistream.zettuce.ZettuceAccuracyTests
	$(JAVA) --enable-native-access=ALL-UNNAMED \
		-Dos.name="Mac OS X" \
		-cp $(JAVA_JAR):zettuce-java/target/test-classes \
		ai.intellistream.zettuce.ZettuceAccuracyTests
	$(MVN) -B test -pl zettuce-java,zettuce-observability,zettuce-spring,zettuce-micronaut

test-rust: c
	$(CARGO) test --manifest-path zettuce-rs/Cargo.toml

test-python: c python
	$(MAKE) -C py-zettuce test

test-jepsen: all
	$(PYTHON) tests-jepsen/jepsen_rdma_suite.py

test-packaging:
	bash tests/test_packaging.sh

clean:
	$(MAKE) -C zettuce-c clean
	rm -rf zettuce-java/target zettuce-java/src/main/resources/META-INF/native \
		zettuce-observability/target zettuce-spring/target zettuce-micronaut/target
	$(CARGO) clean --manifest-path zettuce-rs/Cargo.toml 2>/dev/null || rm -rf zettuce-rs/target
	$(MAKE) -C py-zettuce clean
	$(PYTHON) scripts/sync_c_sources.py --clean
