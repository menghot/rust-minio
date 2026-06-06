use serde::{Serialize, Deserialize};

/// Wire-format header prepended to every shard sent over TCP.
///
/// Frame layout (bytes):
/// ```text
/// [u32: header_len] [bincode(ShardFrame)] [meta_bytes (meta_len bytes)] [shard_payload]
/// ```
///
/// The `u32` length prefix avoids the need for a fragile size hint — the
/// receiver reads 4 bytes to learn the header size, then reads exactly
/// that many bytes for the bincode-encoded header.
///
/// When `meta_len > 0`, the receiver reads `meta_len` bytes after the header
/// and deserializes them as `crate::xl_meta::XlMeta` JSON, then writes
/// `xl.meta` to disk alongside the shard data.
#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct ShardFrame {
    pub object_id: String,
    pub shard_index: usize,
    /// Whether this shard is a parity (rather than data) shard.
    pub is_parity: bool,
    /// Length in bytes of the inline `XlMeta` JSON payload that follows the
    /// header.  0 = no metadata (backward-compatible with older senders).
    pub meta_len: u32,
}

impl ShardFrame {
    /// Serialize the header to bytes, prefixed with an u32 length.
    pub fn to_wire_bytes(&self) -> Vec<u8> {
        let body = bincode::serialize(self).expect("ShardFrame 序列化失败");
        let len = body.len() as u32;
        let mut frame = Vec::with_capacity(4 + body.len());
        frame.extend_from_slice(&len.to_le_bytes());
        frame.extend_from_slice(&body);
        frame
    }

    /// Deserialize a header from bytes that were written by `to_wire_bytes`
    /// (i.e., the 4-byte length prefix has already been consumed).
    pub fn from_wire_bytes(data: &[u8]) -> anyhow::Result<Self> {
        Ok(bincode::deserialize(data)?)
    }
}
