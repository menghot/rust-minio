use clap::Parser;
use std::sync::Arc;

mod decoder;
mod protocol;
mod node;
mod encoder;
mod cluster;
mod dispatcher;
mod s3_api;
mod storage;
mod xl_meta;

#[derive(Parser, Debug)]
#[command(author, version, about)]
struct Args {

    // 通用
    #[arg(long, default_value = "node0")]
    node_id: Option<String>,

    #[arg(long, default_value = "9001")]
    rpc_port: u16,

    // server 模式专用：S3 监听端口，默认 8000
    #[arg(long, default_value = "8000")]
    s3_port: u16,

    #[arg(long, value_delimiter = ',', default_value = "/tmp/disk1")]
    disks: Option<Vec<String>>,

    #[arg(long, value_delimiter = ',', default_value = "127.0.0.1:9001")]
    peers: Option<Vec<String>>,

    #[arg(long, default_value = "4")]
    k: usize,

    #[arg(long, default_value = "2")]
    m: usize,

    #[arg(long)]
    object_id: Option<String>,

    #[arg(long, default_value = "1048576")]
    file_size: usize,

    /// 测试模式：允许 K+M > 节点数（wrap-around），用于单机开发
    #[arg(long)]
    test_mode: bool,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    let node_id = args.node_id.expect("server 模式需要 --node-id");
    let disks = args.disks.expect("server 模式需要 --disks");
    let peers = args.peers.expect("server 模式需要 --peers (包括自己)");
    let k = args.k;
    let m = args.m;
    let peer_port = args.rpc_port;       // 内部通信端口
    let s3_port = args.s3_port;      // S3 HTTP 端口

    println!("启动对等节点 {}: S3端口={}, 内部端口={}, 磁盘={:?}", node_id, s3_port, peer_port, disks);

    // 1. 先启动内部分片接收监听 — 这样其他节点尝试连接时端口已就绪
    let storage_disks = disks.clone();
    let storage_node_id = node_id.clone();
    tokio::spawn(async move {
        if let Err(e) = node::run_storage_node(&storage_node_id, peer_port, &storage_disks).await {
            eprintln!("存储节点监听失败 (端口可能被占用): {}", e);
        }
    });

    // 2. 再连接到其他节点（带重试，因为对等节点可能尚未启动监听）
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    let state = s3_api::AppState::new_server(&node_id, &peers, k, m, &disks, peer_port).await?;

    // 3. 启动 S3 HTTP 服务
    let app = s3_api::build_router(Arc::new(state));
    let addr = format!("0.0.0.0:{}", s3_port);
    let listener = tokio::net::TcpListener::bind(&addr).await?;
    println!("S3 服务已启动，监听 {}", addr);
    axum::serve(listener, app).await?;

    Ok(())
}