use bytes::Bytes;
use tokio::sync::{mpsc, oneshot};
use anyhow::anyhow;

pub struct ShardRequest {
    pub object_id: String,
    pub shard_index: usize,
    pub data: Bytes,
    /// Optional XL metadata (serialized JSON).  When present, the storage
    /// node writes `xl.meta` alongside the shard data.  This should be set
    /// for every stripe so that nodes that receive a shard for the first
    /// time can initialize the object directory.
    pub xl_meta_json: Option<Vec<u8>>,
    pub reply: oneshot::Sender<anyhow::Result<()>>,
}

/// 为存储节点建立长连接，并循环发送分片
pub async fn spawn_node_sender(addr: String) -> anyhow::Result<mpsc::Sender<ShardRequest>> {
    use tokio::net::TcpStream;
    use tokio_util::codec::{FramedWrite, LengthDelimitedCodec};
    use futures::SinkExt;
    use crate::protocol::ShardFrame;

    let stream = TcpStream::connect(&addr).await?;
    let codec = LengthDelimitedCodec::builder()
        .max_frame_length(256 * 1024 * 1024)
        .new_codec();
    let mut framed = FramedWrite::new(stream, codec);

    let (tx, mut rx) = mpsc::channel::<ShardRequest>(256);

    tokio::spawn(async move {
        while let Some(req) = rx.recv().await {
            let meta_len = req.xl_meta_json.as_ref().map(|m| m.len()).unwrap_or(0) as u32;

            let header = ShardFrame {
                object_id: req.object_id,
                shard_index: req.shard_index,
                is_parity: false,
                meta_len,
            };
            let header_wire = header.to_wire_bytes();

            let mut frame = bytes::BytesMut::with_capacity(
                header_wire.len() + meta_len as usize + req.data.len(),
            );
            frame.extend_from_slice(&header_wire);
            if let Some(ref meta) = req.xl_meta_json {
                frame.extend_from_slice(meta);
            }
            frame.extend_from_slice(&req.data);

            let res = framed.send(frame.freeze()).await;
            let _ = req.reply.send(res.map_err(|e| anyhow::anyhow!(e)));
        }
    });

    Ok(tx)
}

pub struct QuorumResult {
    pub success_count: usize,
    pub total_count: usize,
}

/// 通过预先建立的节点连接发送分片。
///
/// Shards are distributed across senders. When there are more shards than
/// senders (e.g., K+M=6 but only 3 nodes), shards wrap around using
/// `senders[i % senders.len()]`. Each shard keeps its original index so
/// storage nodes write the correct `part_N` file.
pub async fn dispatch_with_quorum(
    object_id: String,
    shards: Vec<Bytes>,
    senders: &[mpsc::Sender<ShardRequest>],
    min_success: usize,
    xl_meta_json: Option<Vec<u8>>,
) -> anyhow::Result<QuorumResult> {
    let total = shards.len();
    let num_senders = senders.len();
    assert!(!senders.is_empty(), "至少需要一个发送者");

    let mut futures = Vec::new();

    for (i, shard) in shards.into_iter().enumerate() {
        let tx = senders[i % num_senders].clone();
        let obj = object_id.clone();
        let (reply_tx, reply_rx) = oneshot::channel();

        let req = ShardRequest {
            object_id: obj,
            shard_index: i,
            data: shard,
            xl_meta_json: xl_meta_json.clone(),
            reply: reply_tx,
        };
        tx.send(req).await?;
        futures.push(reply_rx);
    }

    let mut success = 0;
    let mut errors = 0;
    let max_errors = total - min_success;

    for (i, reply) in futures.into_iter().enumerate() {
        match reply.await? {
            Ok(()) => {
                success += 1;
                println!("[Quorum] 分片 {} 成功", i);
                if success >= min_success {
                    return Ok(QuorumResult { success_count: success, total_count: total });
                }
            }
            Err(e) => {
                errors += 1;
                eprintln!("[Quorum] 分片 {} 失败: {}", i, e);
                if errors > max_errors {
                    anyhow::bail!("分发失败: {} 个错误，无法达到法定人数", errors);
                }
            }
        }
    }

    Err(anyhow!("未知错误：分发意外结束"))
}
