use tokio::net::TcpListener;
use tokio::io::AsyncWriteExt;
use tokio_util::codec::{FramedRead, LengthDelimitedCodec};
use futures::StreamExt;
use std::path::PathBuf;
use crate::protocol::ShardFrame;
use crate::xl_meta::XlMeta;

const MAX_FRAME_SIZE: usize = 256 * 1024 * 1024;

pub async fn run_storage_node(node_id: &str, port: u16, disk_paths: &[String]) -> anyhow::Result<()> {
    let addr = format!("0.0.0.0:{}", port);
    let listener = TcpListener::bind(&addr).await?;
    println!("存储节点 {} 启动，监听 {}，磁盘路径: {:?}", node_id, addr, disk_paths);

    for disk in disk_paths {
        tokio::fs::create_dir_all(disk).await?;
    }

    loop {
        let (stream, _) = listener.accept().await?;
        let disks = disk_paths.to_vec();
        let node = node_id.to_string();
        tokio::spawn(async move {
            if let Err(e) = handle_connection(stream, &node, &disks).await {
                eprintln!("连接处理错误: {}", e);
            }
        });
    }
}

async fn handle_connection(
    stream: tokio::net::TcpStream,
    node_id: &str,
    disk_paths: &[String],
) -> anyhow::Result<()> {
    let codec = LengthDelimitedCodec::builder()
        .max_frame_length(MAX_FRAME_SIZE)
        .new_codec();
    let mut framed = FramedRead::new(stream, codec);

    while let Some(Ok(mut frame)) = framed.next().await {
        // Read 4-byte header length prefix
        if frame.len() < 4 {
            eprintln!("收到的数据包太小，忽略");
            continue;
        }
        let len_bytes = frame.split_to(4);
        let header_len = u32::from_le_bytes([len_bytes[0], len_bytes[1], len_bytes[2], len_bytes[3]]) as usize;
        if frame.len() < header_len {
            eprintln!("收到的数据包不完整 (header: {} > frame: {})，忽略", header_len, frame.len());
            continue;
        }
        let header_bytes = frame.split_to(header_len);
        let header: ShardFrame = ShardFrame::from_wire_bytes(&header_bytes)?;

        // Read inline metadata if present
        let meta: Option<XlMeta> = if header.meta_len > 0 {
            if frame.len() < header.meta_len as usize {
                eprintln!("元数据长度 {} 超过剩余帧大小 {}，忽略", header.meta_len, frame.len());
                None
            } else {
                let meta_bytes = frame.split_to(header.meta_len as usize);
                XlMeta::from_json_bytes(&meta_bytes).ok()
            }
        } else {
            None
        };

        let shard_data = frame.freeze();

        // --- XL directory layout: <disk>/<bucket>/<obj_id>/ ---
        // object_id is formatted as "bucket/uuid" (set by the dispatcher)
        let (bucket, obj_id) = match header.object_id.split_once('/') {
            Some((b, o)) => (b, o),
            None => {
                eprintln!("无效的 object_id 格式 (expected bucket/uuid): {}", header.object_id);
                continue;
            }
        };

        let disk = &disk_paths[0];
        let obj_dir = PathBuf::from(disk).join(bucket).join(obj_id);
        tokio::fs::create_dir_all(&obj_dir).await?;

        // Write shard data (APPEND — each stripe adds to part.<index>)
        let part_path = obj_dir.join(format!("part.{}", header.shard_index));
        tokio::fs::OpenOptions::new()
            .create(true).append(true).open(&part_path).await?
            .write_all(&shard_data).await?;

        // Write xl.meta if metadata was included with this shard
        if let Some(ref m) = meta {
            let meta_path = obj_dir.join("xl.meta");
            let meta_json = serde_json::to_vec_pretty(m)?;
            tokio::fs::write(&meta_path, &meta_json).await?;
        }

        let parity_label = if header.is_parity { "[parity]" } else { "" };
        println!(
            "[{}] 已保存 {}/{} part.{} ({} bytes{})",
            node_id, bucket, obj_id, header.shard_index, shard_data.len(), parity_label
        );
    }
    Ok(())
}

/// Read object data back from local disk.  Scans the first disk for the
/// object directory, reads `xl.meta` for metadata, and reassembles data
/// from the available shards.
pub async fn read_object_from_disk(
    disk_paths: &[String],
    bucket: &str,
    obj_id: &str,
) -> Option<(Vec<u8>, XlMeta)> {
    let disk = disk_paths.first()?;
    let obj_dir = PathBuf::from(disk).join(bucket).join(obj_id);

    // Read metadata
    let meta_path = obj_dir.join("xl.meta");
    let meta: XlMeta = {
        let data = tokio::fs::read(&meta_path).await.ok()?;
        XlMeta::from_json_bytes(&data).ok()?
    };

    // Collect available shards
    let k = meta.erasure.data;
    let mut parts: Vec<(usize, Vec<u8>)> = Vec::new();
    for i in 0..(k + meta.erasure.parity) {
        let part_path = obj_dir.join(format!("part.{}", i));
        if let Ok(data) = tokio::fs::read(&part_path).await {
            parts.push((i, data));
        }
    }

    if parts.is_empty() {
        return None;
    }

    // Naive reassembly: concatenate the first K data shards (works when
    // there is a single stripe and all K data shards are local).
    parts.sort_by_key(|(i, _)| *i);
    let data_parts: Vec<&[u8]> = parts
        .iter()
        .filter(|(i, _)| *i < k) // only data shards
        .take(k)
        .map(|(_, d)| d.as_slice())
        .collect();

    if data_parts.len() >= k {
        let total: usize = data_parts.iter().map(|d| d.len()).sum();
        let mut result = Vec::with_capacity(total);
        for d in &data_parts {
            result.extend_from_slice(d);
        }
        result.truncate(meta.stat.size as usize);
        if !result.is_empty() {
            return Some((result, meta));
        }
    }

    None
}
