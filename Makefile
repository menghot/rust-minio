.PHONY: all build clean start-nodes stop-nodes test-upload full-test help \
        start-server stop-server test-mc full-server-test

PEERS ?= 127.0.0.1:9001,127.0.0.1:9002,127.0.0.1:9003,127.0.0.1:9004
K ?= 2
M ?= 2
OBJECT_ID ?= test123
FILE_SIZE ?= 104857600
DISK_BASE ?= /Users/simon/disk

# Server-mode defaults: 4 nodes, K=2 M=2 (exactly K+M=4 unique nodes).
NUM_SERVERS ?= 4
SERVER_K ?= 2
SERVER_M ?= 2
SERVER_S3_PORT ?= 8000

all: build

build:
	cargo build --release

# ---------- storage mode (TCP-only, no HTTP) ----------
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
		echo "Stopping nodes..."; \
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

# ---------- server mode (TCP + S3 HTTP) ----------
# Start NUM_SERVERS server nodes with S3 HTTP endpoints.
# Default: 1 node (K=1, M=1) for simple mc testing.
# For 4 nodes: make start-server NUM_SERVERS=4 SERVER_K=2 SERVER_M=1
start-server: build
	@echo "Starting $(NUM_SERVERS) server node(s) (K=$(SERVER_K), M=$(SERVER_M))..."
	@> /tmp/rust-minio-poc-server.pid
	@for i in $$(seq 1 $(NUM_SERVERS)); do \
		mkdir -p $(DISK_BASE)$$i; \
		PEER_LIST=; \
		for j in $$(seq 1 $(NUM_SERVERS)); do \
			if [ -z "$$PEER_LIST" ]; then \
				PEER_LIST="127.0.0.1:900$$j"; \
			else \
				PEER_LIST="$$PEER_LIST,127.0.0.1:900$$j"; \
			fi; \
		done; \
		DISK_LIST="$(DISK_BASE)$$i"; \
		for j in $$(seq 1 $(NUM_SERVERS)); do \
			if [ $$j -ne $$i ]; then \
				DISK_LIST="$$DISK_LIST,$(DISK_BASE)$$j"; \
			fi; \
		done; \
		S3_PORT=$$(( $(SERVER_S3_PORT) + $$i - 1 )); \
		nohup cargo run --release -- \
			--mode server \
			--node-id node$$i \
			--port 900$$i \
			--s3-port $$S3_PORT \
			--disks $$DISK_LIST \
			--peers $$PEER_LIST \
			--k $(SERVER_K) \
			--m $(SERVER_M) \
			> /tmp/rust-minio-poc-server$$i.log 2>&1 & \
		echo $$! >> /tmp/rust-minio-poc-server.pid; \
		echo "  server$$i: internal=900$$i, S3=$$S3_PORT (write=$(DISK_BASE)$$i, read=all, pid=$$(tail -1 /tmp/rust-minio-poc-server.pid))"; \
	done
	@sleep 3
	@echo "Server node(s) started. Logs in /tmp/rust-minio-poc-server*.log"
	@echo ""
	@echo "Configure mc:"
	@echo "  mc alias set myminio http://localhost:$(SERVER_S3_PORT) minioadmin minioadmin"
	@echo "  mc mb myminio/test-bucket"
	@echo "  mc put <file> myminio/test-bucket/"

stop-server:
	@if [ -f /tmp/rust-minio-poc-server.pid ]; then \
		echo "Stopping server nodes..."; \
		kill $$(cat /tmp/rust-minio-poc-server.pid) 2>/dev/null || true; \
		rm -f /tmp/rust-minio-poc-server.pid; \
		echo "Server nodes stopped."; \
	else \
		echo "No server PID file found."; \
	fi

# Quick mc test: start 1 server, run mc put, stop
test-mc: start-server
	@echo "--- mc put test ---"
	@echo "Create temp file..." && \
	dd if=/dev/urandom of=/tmp/test-mc-upload.bin bs=1024 count=64 2>/dev/null && \
	echo "Configure mc alias..." && \
	mc alias set myminio http://localhost:$(SERVER_S3_PORT) minioadmin minioadmin 2>&1 && \
	echo "Create bucket..." && \
	mc mb myminio/test-bucket 2>&1 || true && \
	echo "Upload file..." && \
	mc put /tmp/test-mc-upload.bin myminio/test-bucket/ 2>&1 && \
	echo "List bucket..." && \
	mc ls myminio/test-bucket/ 2>&1 && \
	echo "Stat object..." && \
	mc stat myminio/test-bucket/test-mc-upload.bin 2>&1 && \
	echo "--- mc test PASSED ---" && \
	rm -f /tmp/test-mc-upload.bin
	$(MAKE) stop-server

full-server-test: start-server
	@sleep 1
	@echo "--- full server test ---"
	dd if=/dev/urandom of=/tmp/test-server-upload.bin bs=1024 count=64 2>/dev/null
	mc alias set myminio http://localhost:$(SERVER_S3_PORT) minioadmin minioadmin 2>&1
	mc mb myminio/test-bucket 2>&1 || true
	mc put /tmp/test-server-upload.bin myminio/test-bucket/ 2>&1
	mc ls myminio/test-bucket/ 2>&1
	mc stat myminio/test-bucket/test-server-upload.bin 2>&1
	rm -f /tmp/test-server-upload.bin
	@echo "--- full server test done ---"
	$(MAKE) stop-server

clean:
	cargo clean
	rm -rf /tmp/rust-minio-poc-node*.log /tmp/rust-minio-poc-nodes.pid \
	       /tmp/rust-minio-poc-server*.log /tmp/rust-minio-poc-server.pid \
	       /tmp/disk* /tmp/test-mc-upload.bin /tmp/test-server-upload.bin \
	       $(DISK_BASE)*

help:
	@echo "Usage:"
	@echo "  make build            - Build release binary"
	@echo ""
	@echo "  Storage mode (TCP-only):"
	@echo "  make start-nodes      - Start 4 storage nodes in background"
	@echo "  make stop-nodes       - Stop all nodes"
	@echo "  make test-upload      - Run coordinator upload (nodes must be running)"
	@echo "  make full-test        - Start nodes, upload, stop nodes"
	@echo ""
	@echo "  Server mode (TCP + S3 HTTP, for mc testing, default: 4 nodes K=2 M=2):"
	@echo "  make start-server     - Start $(NUM_SERVERS) server nodes (S3 ports $(SERVER_S3_PORT)-$$(($(SERVER_S3_PORT)+$(NUM_SERVERS)-1)))"
	@echo "  make stop-server      - Stop server nodes"
	@echo "  make test-mc          - Start servers, run mc put/ls/stat, stop"
	@echo "  make full-server-test - Start servers, full mc workflow, stop"
	@echo ""
	@echo "  make clean            - Remove build artifacts and temp data"
	@echo ""
	@echo "Customizable variables:"
	@echo "  PEERS=$(PEERS)"
	@echo "  K=$(K)  M=$(M)"
	@echo "  NUM_SERVERS=$(NUM_SERVERS)   (number of server nodes)"
	@echo "  SERVER_K=$(SERVER_K)         (K data shards)"
	@echo "  SERVER_M=$(SERVER_M)         (M parity shards, must have K+M <= NUM_SERVERS)"
	@echo "  SERVER_S3_PORT=$(SERVER_S3_PORT) (first S3 HTTP port)"
	@echo "  OBJECT_ID=$(OBJECT_ID)"
	@echo "  FILE_SIZE=$(FILE_SIZE)"
