//! MinIO-compatible XL storage format metadata.
//!
//! Every object stored in the cluster gets a `xl.meta` file written alongside
//! its erasure-coded shards.  The metadata is self-contained — the cluster can
//! be rebuilt by scanning disks, without a central database.
//!
//! On-disk layout (one directory per object):
//! ```text
//! <disk>/<bucket>/<obj-uuid>/
//! ├── xl.meta
//! ├── part.0
//! ├── part.1
//! ├── ...
//! └── part.<K+M-1>
//! ```

use serde::{Deserialize, Serialize};

/// Top-level XL metadata written to `xl.meta` on every node that holds a
/// shard of the object.
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct XlMeta {
    /// Format version, e.g. "1.0"
    pub version: String,
    /// Always "xl"
    pub format: String,
    /// The UUID used as the object directory name
    pub obj_id: String,
    /// The S3 object key (bucket/key), so the mapping can be reconstructed
    /// from disk after a restart.
    pub s3_key: String,
    /// Object statistics (size, etag, content-type, …)
    pub stat: XlStat,
    /// Erasure-coding parameters
    pub erasure: XlErasureInfo,
}

/// Per-object metadata (the "stat" portion of XL metadata).
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct XlStat {
    pub size: u64,
    pub etag: String,
    pub content_type: String,
    /// ISO-8601 timestamp
    pub last_modified: String,
}

/// Erasure-coding configuration stored alongside each object.
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct XlErasureInfo {
    /// Number of data shards (K)
    pub data: usize,
    /// Number of parity shards (M)
    pub parity: usize,
    /// Shard size in bytes (data portion of each shard)
    pub block_size: usize,
    /// Which shard indices were assigned to this node (may be a subset)
    pub distribution: Vec<usize>,
}

impl XlMeta {
    pub fn new(
        obj_id: String,
        s3_key: String,
        size: u64,
        etag: String,
        content_type: String,
        last_modified: String,
        k: usize,
        m: usize,
        shard_size: usize,
        distribution: Vec<usize>,
    ) -> Self {
        Self {
            version: "1.0".into(),
            format: "xl".into(),
            obj_id,
            s3_key,
            stat: XlStat {
                size,
                etag,
                content_type,
                last_modified,
            },
            erasure: XlErasureInfo {
                data: k,
                parity: m,
                block_size: shard_size,
                distribution,
            },
        }
    }

    /// Serialize to JSON bytes for wire transfer or disk storage.
    pub fn to_json_bytes(&self) -> Vec<u8> {
        serde_json::to_vec(self).expect("XlMeta 序列化失败")
    }

    /// Deserialize from JSON bytes.
    pub fn from_json_bytes(data: &[u8]) -> anyhow::Result<Self> {
        Ok(serde_json::from_slice(data)?)
    }
}
