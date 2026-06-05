# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Build & Run

```bash
# Build release binary
cargo build --release

# Start 4 storage nodes in background (ports 9001-9004, disks at /tmp/disk1-4)
make start-nodes

# Run coordinator to upload a test object
make test-upload

# Full end-to-end: start nodes → upload → stop nodes
make full-test

# Stop nodes and clean temp data
make stop-nodes
make clean
```

Customize with env vars: `PEERS`, `K`, `M`, `OBJECT_ID`, `FILE_SIZE`, `DISK_BASE` (see `Makefile` lines 3-8).

Run directly with `cargo run --release -- --mode <mode> ...` (see `src/main.rs` Args struct for all flags).

## Architecture

This is a distributed object storage proof-of-concept inspired by MinIO. It splits objects into erasure-coded shards and distributes them across storage nodes. Three operating modes:

- **`storage`** — A dumb storage node that listens on TCP, receives framed shard data, and writes shards to local disk.
- **`coordinator`** — A one-shot upload client: generates synthetic data, encodes it into shards (K data + M parity), and dispatches them to storage nodes with quorum.
- **`server`** — Combines storage + S3-compatible HTTP API in one process. Each server node runs both a TCP shard receiver (internal) and an HTTP S3 endpoint (external on `--s3-port`). Servers connect to each other for shard distribution.

### Data flow (coordinator mode)

```
generate data → AsyncEcEncoder (Reed-Solomon, rayon thread pool) → dispatcher (quorum fan-out over persistent TCP)
```

### Data flow (server / S3 PUT)

```
HTTP PUT → S3 API handler → EC encode → cluster.select_nodes() → dispatch shards to peer nodes (including local disk write)
```

### Key modules

| File | Role |
|---|---|
| `main.rs` | CLI entry point, mode dispatch, inline `coordinator` module |
| `protocol.rs` | `ShardFrame` wire struct — bincode-serialized header prepended to each shard |
| `node.rs` | Storage node TCP server — receives length-delimited frames, writes to `$DISK/objects/<obj>.part_<idx>` |
| `encoder.rs` | `AsyncEcEncoder` — wraps `reed-solomon-erasure` encode calls, offloaded to rayon via `oneshot` channel so it doesn't block the tokio runtime |
| `dispatcher.rs` | `spawn_node_sender` opens persistent TCP connections; `dispatch_with_quorum` fans out shards and returns once K+1 successes (or errors exceed tolerance) |
| `cluster.rs` | `ClusterTopology` — deterministic node selection: hashes object ID, then picks N consecutive nodes in ring order |
| `s3_api.rs` | Axum HTTP server with `PUT/GET/DELETE/POST /:bucket/*key` and `GET /:bucket` for list. Supports multipart upload initiation, part upload, and completion. Stores metadata in-memory (`RwLock<HashMap>`). |

### Design conventions

- **Encoding pipeline**: The encoder pads stripe data to K-aligned, splits into K equal shards, appends M empty parity shards, then calls `encoder.encode()` in-place. All encoding runs on rayon's thread pool — the async wrapper sends the result back via a `oneshot` channel.
- **Quorum**: Writes succeed once `K+1` nodes acknowledge (any K data shards can reconstruct the full stripe). This tolerates up to `M-1` node failures.
- **Framing**: TCP messages use `LengthDelimitedCodec` with a 256 MiB max frame. Each frame = `[ShardFrame header bytes][shard payload bytes]`.
- **Node selection**: Object ID → hash → pick N nodes deterministically (ring-walk from the hash mod node-count). This ensures consistent placement without a central metadata store.
- **S3 compatibility**: The API is partial — `GET /:bucket` with `?prefix=` returns S3-format XML. Multipart uploads return valid XML but store data in-memory (no actual multipart assembly to disk yet).
