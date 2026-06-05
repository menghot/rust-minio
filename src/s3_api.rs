use std::collections::HashMap;
use std::sync::Arc;
use axum::{
    body::Body,
    extract::{Path, Query, State},
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get},
    Router,
};
use bytes::Bytes;
use tokio::sync::{mpsc, RwLock};
use md5::{Md5, Digest};
use crate::cluster::ClusterTopology;
use crate::encoder::AsyncEcEncoder;
use crate::dispatcher;
use std::path::PathBuf;

#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct ObjectMeta {
    pub size: u64,
    pub etag: String,
    pub content_type: String,
    pub last_modified: String,
}

pub struct AppState {
    pub topology: Arc<ClusterTopology>,
    pub encoder: Arc<AsyncEcEncoder>,
    pub peer_senders: HashMap<String, mpsc::Sender<dispatcher::ShardRequest>>, // key: peer地址
    pub metadata: RwLock<HashMap<String, ObjectMeta>>,
    pub k: usize,
    pub m: usize,
    pub min_quorum: usize,
}

fn object_key(bucket: &str, key: &str) -> String {
    format!("{}/{}", bucket, key)
}
fn xml_resp(status: StatusCode, body: String) -> Response {
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/xml")
        .body(Body::from(body))
        .unwrap()
}

// ---------- 处理器 ----------
async fn put_object(
    State(state): State<Arc<AppState>>,
    Path((bucket, key)): Path<(String, String)>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let ct = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/octet-stream")
        .to_string();
    let (size, etag) = match state.store_object(&bucket, &key, body).await {
        Ok(v) => v,
        Err(e) => {
            return xml_resp(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!(
                    "<Error><Code>InternalError</Code><Message>{}</Message></Error>",
                    e
                ),
            )
        }
    };
    let meta = ObjectMeta {
        size,
        etag: etag.clone(),
        content_type: ct,
        last_modified: chrono::Utc::now().to_rfc3339(),
    };
    state
        .metadata
        .write()
        .await
        .insert(object_key(&bucket, &key), meta);
    Response::builder()
        .status(StatusCode::OK)
        .header("ETag", etag)
        .body(Body::empty())
        .unwrap()
}

async fn get_object(
    State(state): State<Arc<AppState>>,
    Path((bucket, key)): Path<(String, String)>,
) -> Response {
    if let Some(m) = state
        .metadata
        .read()
        .await
        .get(&object_key(&bucket, &key))
        .cloned()
    {
        // 这里用占位 body；真实实现应从磁盘或远端读取
        let body = vec![0u8; m.size as usize];
        Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, m.content_type)
            .header("ETag", m.etag)
            .header("Content-Length", m.size.to_string())
            .body(Body::from(body))
            .unwrap()
    } else {
        xml_resp(
            StatusCode::NOT_FOUND,
            "<Error><Code>NoSuchKey</Code></Error>".into(),
        )
    }
}

async fn delete_object(
    State(state): State<Arc<AppState>>,
    Path((bucket, key)): Path<(String, String)>,
) -> impl IntoResponse {
    state.metadata.write().await.remove(&object_key(&bucket, &key));
    StatusCode::NO_CONTENT
}

async fn list_objects(
    State(state): State<Arc<AppState>>,
    Path(bucket): Path<String>,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    let prefix = params.get("prefix").cloned().unwrap_or_default();
    let meta = state.metadata.read().await;
    let bucket_prefix = format!("{}/", bucket);
    let bp_len = bucket_prefix.len();
    let mut keys: Vec<String> = meta
        .keys()
        .filter(|k| {
            k.starts_with(&bucket_prefix)
                && k[bp_len..].starts_with(&prefix)
        })
        .map(|k| k[bp_len..].to_string())
        .collect();
    keys.sort();
    let mut xml = format!(
        "<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Name>{}</Name><Prefix>{}</Prefix><IsTruncated>false</IsTruncated>",
        bucket, prefix
    );
    for key in keys {
        if let Some(meta) = meta.get(&format!("{}/{}", bucket, key)) {
            xml.push_str(&format!(
                "<Contents><Key>{}</Key><Size>{}</Size><ETag>{}</ETag><LastModified>{}</LastModified></Contents>",
                key, meta.size, meta.etag, meta.last_modified
            ));
        }
    }
    xml.push_str("</ListBucketResult>");
    xml_resp(StatusCode::OK, xml)
}

// 统一多分片上传处理器
async fn multipart_handler(
    State(state): State<Arc<AppState>>,
    Path((bucket, key)): Path<(String, String)>,
    Query(params): Query<HashMap<String, String>>,
    body: Bytes,
) -> Response {
    if params.contains_key("uploads") && params.len() == 1 {
        let upload_id = uuid::Uuid::new_v4().to_string();
        return xml_resp(
            StatusCode::OK,
            format!(
                "<InitiateMultipartUploadResult><Bucket>{}</Bucket><Key>{}</Key><UploadId>{}</UploadId></InitiateMultipartUploadResult>",
                bucket, key, upload_id
            ),
        );
    }
    if let Some(_upload_id) = params.get("uploadId") {
        if params.contains_key("partNumber") {
            let etag = format!("{:x}", Md5::digest(&body[..]));
            return Response::builder()
                .status(StatusCode::OK)
                .header("ETag", etag)
                .body(Body::empty())
                .unwrap();
        } else {
            let etag = format!("{:x}", Md5::digest(&body[..]));
            let meta = ObjectMeta {
                size: body.len() as u64,
                etag: etag.clone(),
                content_type: "application/octet-stream".into(),
                last_modified: chrono::Utc::now().to_rfc3339(),
            };
            state
                .metadata
                .write()
                .await
                .insert(object_key(&bucket, &key), meta);
            return xml_resp(
                StatusCode::OK,
                format!(
                    "<CompleteMultipartUploadResult><Bucket>{}</Bucket><Key>{}</Key><ETag>{}</ETag></CompleteMultipartUploadResult>",
                    bucket, key, etag
                ),
            );
        }
    }
    Response::builder()
        .status(StatusCode::NO_CONTENT)
        .body(Body::empty())
        .unwrap()
}

async fn health() -> impl IntoResponse {
    StatusCode::OK
}

// ---------- 应用逻辑 ----------
impl AppState {
    /// 创建一个对等节点，包含到其他节点的连接，以及本地磁盘写入器
    pub async fn new_server(
        self_node_id: &str,
        peers: &[String],
        k: usize,
        m: usize,
        disk_paths: &[String],
    ) -> anyhow::Result<Self> {
        let topology = Arc::new(ClusterTopology::new(peers.to_vec()));
        let encoder = Arc::new(AsyncEcEncoder::new(k, m)?);
        let mut peer_senders = HashMap::new();

        // 自己的地址必须存在于 peers 中
        let self_addr = peers
            .iter()
            .find(|p| p.contains(self_node_id) || p.starts_with(self_node_id))
            .ok_or_else(|| anyhow::anyhow!("无法在 peers 中找到自己: {}", self_node_id))?
            .clone();

        // 建立到其他节点的长连接
        for addr in peers {
            if addr == &self_addr {
                continue;
            }
            let tx = dispatcher::spawn_node_sender(addr.clone()).await?;
            peer_senders.insert(addr.clone(), tx);
        }

        // 为本节点创建一个本地写入任务，并生成 sender
        let disks = disk_paths.to_vec();
        let (local_tx, mut local_rx) = mpsc::channel::<dispatcher::ShardRequest>(256);
        tokio::spawn(async move {
            while let Some(req) = local_rx.recv().await {
                // 本地写入：选择第一个磁盘目录
                let disk = &disks[0];
                let mut path = PathBuf::from(disk);
                path.push(format!("objects/{}.part_{}", req.object_id, req.shard_index));
                if let Some(parent) = path.parent() {
                    let _ = tokio::fs::create_dir_all(parent).await;
                }
                let _ = tokio::fs::write(&path, &req.data).await;
                let _ = req.reply.send(Ok(()));
            }
        });
        peer_senders.insert(self_addr.clone(), local_tx);

        Ok(Self {
            topology,
            encoder,
            peer_senders,
            metadata: RwLock::new(HashMap::new()),
            k,
            m,
            min_quorum: k + 1,
        })
    }

    /// 存储对象：编码并分发到所有目标节点（包括本地）
    async fn store_object(&self, bucket: &str, _key: &str, data: Bytes) -> anyhow::Result<(u64, String)> {
        let file_size = data.len() as u64;
        let shard_size: usize = 64 * 1024;
        let stripe_size = self.k * shard_size;
        let total_stripes = (data.len() + stripe_size - 1) / stripe_size;

        let obj_id = uuid::Uuid::new_v4().to_string();
        let mut etag_hasher = Md5::new();

        for i in 0..total_stripes {
            let start = i * stripe_size;
            let end = std::cmp::min(start + stripe_size, data.len());
            let stripe_data = data.slice(start..end).to_vec();
            etag_hasher.update(&stripe_data);

            let shards = self.encoder.encode_stripe(stripe_data).await?;
            let targets = self.topology.select_nodes(&obj_id, self.k + self.m)?;
            let obj_with_stripe = format!("{}/{}", bucket, &obj_id);
            let senders: Vec<_> = targets
                .iter()
                .map(|addr| {
                    self.peer_senders
                        .get(addr)
                        .cloned()
                        .expect("missing sender for node")
                })
                .collect();
            dispatcher::dispatch_with_quorum(obj_with_stripe, shards, &senders, self.min_quorum).await?;
        }
        let etag = format!("{:x}", etag_hasher.finalize());
        Ok((file_size, etag))
    }
}

// ---------- 路由 ----------
// 注意：axum 的路径参数语法使用 :name 和 /*wildcard
pub fn build_router(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/health", get(health))
        .route("/:bucket/*key", get(get_object).put(put_object).delete(delete_object).post(multipart_handler))
        .route("/:bucket", get(list_objects))
        .with_state(state)
}
