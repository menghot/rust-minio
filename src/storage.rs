//! Storage abstraction layer.
//!
//! `StorageApi` decouples object-layer logic from the underlying disk I/O.
//! This enables:
//! - Standard `tokio::fs` for portability (default)
//! - `tokio-uring` / `O_DIRECT` for extreme Linux performance (feature gate)
//! - In-memory mock for unit tests

use std::path::Path;
use bytes::Bytes;

/// Abstract local disk I/O for shard storage.
#[async_trait::async_trait]
pub trait StorageApi: Send + Sync + 'static {
    /// Create a directory (recursive).
    async fn create_dir_all(&self, path: &Path) -> anyhow::Result<()>;

    /// Write all bytes to a file (overwrite).
    async fn write(&self, path: &Path, data: &[u8]) -> anyhow::Result<()>;

    /// Append bytes to a file.
    async fn append(&self, path: &Path, data: &[u8]) -> anyhow::Result<()>;

    /// Read entire file.
    async fn read(&self, path: &Path) -> anyhow::Result<Vec<u8>>;

    /// Read a byte range [offset, offset+len) from a file.
    async fn read_range(&self, path: &Path, offset: u64, len: usize) -> anyhow::Result<Vec<u8>>;
}

// ── tokio::fs backend (default) ────────────────────────

pub struct TokioFsStorage;

#[async_trait::async_trait]
impl StorageApi for TokioFsStorage {
    async fn create_dir_all(&self, path: &Path) -> anyhow::Result<()> {
        tokio::fs::create_dir_all(path).await?;
        Ok(())
    }

    async fn write(&self, path: &Path, data: &[u8]) -> anyhow::Result<()> {
        tokio::fs::write(path, data).await?;
        Ok(())
    }

    async fn append(&self, path: &Path, data: &[u8]) -> anyhow::Result<()> {
        use tokio::io::AsyncWriteExt;
        tokio::fs::OpenOptions::new()
            .create(true).append(true).open(path).await?
            .write_all(data).await?;
        Ok(())
    }

    async fn read(&self, path: &Path) -> anyhow::Result<Vec<u8>> {
        Ok(tokio::fs::read(path).await?)
    }

    async fn read_range(&self, path: &Path, offset: u64, len: usize) -> anyhow::Result<Vec<u8>> {
        use tokio::io::AsyncReadExt;
        let mut f = tokio::fs::File::open(path).await?;
        let mut buf = vec![0u8; len];
        f.read_exact(&mut buf).await?;
        Ok(buf)
    }
}
