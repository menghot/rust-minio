use clap::Parser;
use std::sync::Arc;
use std::collections::HashMap;
use tokio::sync::mpsc;

mod chunked_decoder;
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
    #[arg(long)]
    mode: String,

    // 通用
    #[arg(long)]
    node_id: Option<String>,

    #[arg(long, default_value = "9000")]
    port: u16,

    // storage 模式 (已废弃，保留兼容)
    #[arg(long, value_delimiter = ',')]
    disks: Option<Vec<String>>,

    // coordinator / s3-server / server 模式
    #[arg(long, value_delimiter = ',')]
    peers: Option<Vec<String>>,

    #[arg(long, default_value = "4")]
    k: usize,

    #[arg(long, default_value = "2")]
    m: usize,

    #[arg(long)]
    object_id: Option<String>,

    #[arg(long, default_value = "1048576")]
    file_size: usize,

    // server 模式专用：S3 监听端口，默认 8000
    #[arg(long, default_value = "8000")]
    s3_port: u16,

    /// 测试模式：允许 K+M > 节点数（wrap-around），用于单机开发
    #[arg(long)]
    test_mode: bool,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();

    match args.mode.as_str() {
        "storage" => {
            let node_id = args.node_id.expect("storage 模式需要 --node-id");
            let disks = args.disks.expect("storage 模式需要 --disks");
            node::run_storage_node(&node_id, args.port, &disks).await?;
        }
        "coordinator" => {
            let peers = args.peers.expect("coordinator 模式需要 --peers");
            let object_id = args.object_id.expect("coordinator 模式需要 --object-id");
            coordinator::run_coordinator(&peers, args.k, args.m, &object_id, args.file_size).await?;
        }
        "server" => {
            let node_id = args.node_id.expect("server 模式需要 --node-id");
            let disks = args.disks.expect("server 模式需要 --disks");
            let peers = args.peers.expect("server 模式需要 --peers (包括自己)");
            let k = args.k;
            let m = args.m;
            let peer_port = args.port;       // 内部通信端口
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
        }
        _ => eprintln!("未知模式: {}，可选 storage / coordinator / server", args.mode),
    }

    Ok(())
}

mod coordinator {
    use super::*;
    use crate::encoder::AsyncEcEncoder;
    use crate::cluster::ClusterTopology;
    use crate::dispatcher;
    use bytes::Bytes;

    pub async fn run_coordinator(
        peers: &[String],
        k: usize,
        m: usize,
        object_id: &str,
        file_size: usize,
    ) -> anyhow::Result<()> {
        println!("Coordinator 启动: K={}, M={}, Peers={:?}", k, m, peers);

        let mut sender_map: HashMap<String, mpsc::Sender<dispatcher::ShardRequest>> = HashMap::new();
        for addr in peers {
            let tx = dispatcher::spawn_node_sender(addr.clone()).await?;
            sender_map.insert(addr.clone(), tx);
        }

        let topology = Arc::new(ClusterTopology::new(peers.to_vec()));
        let encoder = Arc::new(AsyncEcEncoder::new(k, m)?);

        let shard_size: usize = 64 * 1024;
        let stripe_size = k * shard_size;
        let total_stripes = (file_size + stripe_size - 1) / stripe_size;

        let (tx_encoder, mut rx_encoder) = mpsc::channel::<(usize, Vec<u8>)>(8);
        let (tx_dispatcher, mut rx_dispatcher) = mpsc::channel::<(usize, Vec<Bytes>)>(8);

        let min_quorum = k + 1;
        let obj_id = object_id.to_string();

        let dispatcher_handle = tokio::spawn({
            let topology = topology.clone();
            let obj_id = obj_id.clone();
            let sender_map = sender_map.clone();
            async move {
                while let Some((stripe_idx, shards)) = rx_dispatcher.recv().await {
                    let targets = topology.select_addrs(&obj_id, k + m).unwrap();
                    let obj_with_stripe = format!("{}-{}", obj_id, stripe_idx);
                    let senders: Vec<_> = targets.iter().map(|addr| sender_map.get(addr).unwrap().clone()).collect();
                    match dispatcher::dispatch_with_quorum(
                        obj_with_stripe,
                        shards,
                        &senders,
                        min_quorum,
                        None, // coordinator mode doesn't send XL metadata
                    ).await {
                        Ok(res) => println!("Stripe {} 上传成功: {}/{}", stripe_idx, res.success_count, res.total_count),
                        Err(e) => eprintln!("Stripe {} 上传失败: {}", stripe_idx, e),
                    }
                }
            }
        });

        let encoder_handle = tokio::spawn({
            let encoder = encoder.clone();
            async move {
                while let Some((stripe_idx, data)) = rx_encoder.recv().await {
                    let shards = encoder.encode_stripe(data).await.unwrap();
                    tx_dispatcher.send((stripe_idx, shards)).await.unwrap();
                }
            }
        });

        for i in 0..total_stripes {
            let size = if (i + 1) * stripe_size > file_size { file_size - i * stripe_size } else { stripe_size };
            tx_encoder.send((i, vec![0xAB; size])).await?;
        }
        drop(tx_encoder);
        encoder_handle.await?;
        dispatcher_handle.await?;

        println!("对象 {} 流水分块上传完成（共 {} stripes）", obj_id, total_stripes);
        Ok(())
    }
}
