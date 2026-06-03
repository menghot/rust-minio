.PHONY: all build clean start-nodes stop-nodes test-upload full-test help

PEERS ?= 127.0.0.1:9001,127.0.0.1:9002,127.0.0.1:9003,127.0.0.1:9004
K ?= 2
M ?= 2
OBJECT_ID ?= test123
FILE_SIZE ?= 104857600
DISK_BASE ?= /tmp/disk

all: build

build:
	cargo build --release

start-nodes:
	@echo "Starting 4 storage nodes..."
	@> /tmp/rust-minio-poc-nodes.pid
	@for i in 1 2 3 4; do \
		DISK=$(DISK_BASE)$$i; \
		mkdir -p $$DISK; \
		nohup cargo run --release -- \
			--mode storage \
			--node-id node$$i \
			--port 900$$i \
			--disks $$DISK \
			> /tmp/rust-minio-poc-node$$i.log 2>&1 & \
		echo $$! >> /tmp/rust-minio-poc-nodes.pid; \
		echo "  node$$i on port 900$$i (disk=$$DISK, pid=$$(tail -1 /tmp/rust-minio-poc-nodes.pid))"; \
	done
	@echo "All nodes started. Logs in /tmp/rust-minio-poc-node*.log"

stop-nodes:
	@if [ -f /tmp/rust-minio-poc-nodes.pid ]; then \
		echo "Stopping storage nodes..."; \
		kill $$(cat /tmp/rust-minio-poc-nodes.pid) 2>/dev/null || true; \
		rm -f /tmp/rust-minio-poc-nodes.pid; \
		echo "Nodes stopped."; \
	else \
		echo "No PID file found. Nodes may not be running."; \
	fi

test-upload: build
	cargo run --release -- \
		--mode coordinator \
		--peers $(PEERS) \
		--k $(K) \
		--m $(M) \
		--object-id $(OBJECT_ID) \
		--file-size $(FILE_SIZE)

full-test: start-nodes
	@sleep 2
	@echo "Running upload test..."
	$(MAKE) test-upload
	@echo "Test finished, stopping nodes..."
	$(MAKE) stop-nodes

clean:
	cargo clean
	rm -rf /tmp/rust-minio-poc-node*.log /tmp/rust-minio-poc-nodes.pid /tmp/disk*

help:
	@echo "Usage:"
	@echo "  make build          - Build release binary"
	@echo "  make start-nodes    - Start 4 storage nodes in background"
	@echo "  make stop-nodes     - Stop all storage nodes"
	@echo "  make test-upload    - Run coordinator upload (nodes must be running)"
	@echo "  make full-test      - Start nodes, upload, stop nodes"
	@echo "  make clean          - Remove build artifacts and temp data"
	@echo ""
	@echo "Customizable variables (e.g., make test-upload FILE_SIZE=1048576):"
	@echo "  PEERS=$(PEERS)"
	@echo "  K=$(K)"
	@echo "  M=$(M)"
	@echo "  OBJECT_ID=$(OBJECT_ID)"
	@echo "  FILE_SIZE=$(FILE_SIZE)"
