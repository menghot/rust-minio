use tokio::net::TcpListener;
use tokio_util::codec::{FramedRead, LengthDelimitedCodec};
use futures::StreamExt;
use std::path::PathBuf;
use crate::protocol::ShardFrame;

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
        let header_size = ShardFrame::serialized_size_hint();
        if frame.len() < header_size {
            eprintln!("收到的数据包太小，忽略");
            continue;
        }
        let header_bytes = frame.split_to(header_size);
        let header: ShardFrame = bincode::deserialize(&header_bytes)?;
        let shard_data = frame.freeze();

        let disk = &disk_paths[0];
        let mut path = PathBuf::from(disk);
        path.push(format!("objects/{}.part_{}", header.object_id, header.shard_index));
        tokio::fs::create_dir_all(path.parent().unwrap()).await?;
        tokio::fs::write(&path, &shard_data).await?;

        println!(
            "[{}] 已保存对象 {} 分片 {} ({} bytes, parity={})",
            node_id, header.object_id, header.shard_index, shard_data.len(), header.is_parity
        );
    }
    Ok(())
}
