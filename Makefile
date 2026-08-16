VALKEY_SERVER ?= ../valkey/src/valkey-server
MODULE := target/release/libvalkey_tenant_memory.so

.PHONY: all build test integration stress

all: build

build:
	cargo build --release

test:
	cargo test

integration: build
	python tests/integration.py --server $(VALKEY_SERVER) --module $(MODULE)

stress: build
	python tests/stress.py --server $(VALKEY_SERVER) --module $(MODULE)
