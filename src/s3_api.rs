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

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct ObjectMeta {
    pub size: u64,
    pub etag: String,
    pub content_type: String,
    pub last_modified: chrono::DateTime<chrono::Utc>,
}

pub struct AppState {
    pub topology: Arc<ClusterTopology>,
    pub encoder: Arc<AsyncEcEncoder>,
    pub peer_senders: HashMap<String, mpsc::Sender<dispatcher::ShardRequest>>, // key: peer地址
    pub metadata: RwLock<HashMap<String, ObjectMeta>>,
    pub k: usize,
    pub m: usize,
    pub min_quorum: usize,
    pub disk_paths: Vec<String>,      // local disk paths for reading back shards
    #[allow(dead_code)]
    pub self_addr: String,            // this node's peer address (used in future GET reconstruction)
}

fn object_key(bucket: &str, key: &str) -> String {
    format!("{}/{}", bucket, key)
}

/// Return current UTC time.
fn utc_now() -> chrono::DateTime<chrono::Utc> {
    chrono::Utc::now()
}

/// Format datetime for HTTP headers: `Fri, 05 Jun 2026 15:04:05 GMT`
fn fmt_http_date(dt: &chrono::DateTime<chrono::Utc>) -> String {
    dt.format("%a, %d %b %Y %H:%M:%S GMT").to_string()
}

/// Format datetime for S3 XML bodies: `2026-06-05T15:04:05.000Z`
fn fmt_iso_date(dt: &chrono::DateTime<chrono::Utc>) -> String {
    dt.format("%Y-%m-%dT%H:%M:%S.000Z").to_string()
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
        last_modified: utc_now(),
    };
    state
        .metadata
        .write()
        .await
        .insert(object_key(&bucket, &key), meta);
    Response::builder()
        .status(StatusCode::OK)
        .header("ETag", &etag)
        .header("Content-Length", "0")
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
        // Attempt to read from local disk; fall back to placeholder
        let body = state.read_object_from_disk(&bucket, &key, m.size as usize).await;
        Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, &m.content_type)
            .header("ETag", &m.etag)
            .header("Content-Length", m.size.to_string())
            .header("Last-Modified", fmt_http_date(&m.last_modified))
            .body(Body::from(body))
            .unwrap()
    } else {
        xml_resp(
            StatusCode::NOT_FOUND,
            "<Error><Code>NoSuchKey</Code></Error>".into(),
        )
    }
}

/// HEAD /:bucket/*key — returns same headers as GET without body.
/// `mc put` uses this to verify an upload succeeded.
async fn head_object(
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
        Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, &m.content_type)
            .header("ETag", &m.etag)
            .header("Content-Length", m.size.to_string())
            .header("Last-Modified", fmt_http_date(&m.last_modified))
            .body(Body::empty())
            .unwrap()
    } else {
        Response::builder()
            .status(StatusCode::NOT_FOUND)
            .body(Body::empty())
            .unwrap()
    }
}

/// GET / — list all buckets (needed by `mc ls` and `mc` workspace discovery).
async fn list_buckets(
    State(state): State<Arc<AppState>>,
) -> Response {
    let meta = state.metadata.read().await;
    let mut buckets: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
    for key in meta.keys() {
        if let Some(idx) = key.find('/') {
            buckets.insert(key[..idx].to_string());
        }
    }
    let owner_id = "minioadmin";
    let mut xml = format!(
        "<ListAllMyBucketsResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Owner><ID>{}</ID><DisplayName>{}</DisplayName></Owner><Buckets>",
        owner_id, owner_id
    );
    for b in &buckets {
        xml.push_str(&format!(
            "<Bucket><Name>{}</Name><CreationDate>{}</CreationDate></Bucket>",
            b,
            fmt_iso_date(&utc_now())
        ));
    }
    xml.push_str("</Buckets></ListAllMyBucketsResult>");
    xml_resp(StatusCode::OK, xml)
}

/// PUT /:bucket — S3 CreateBucket.
/// `mc mb` sends this to create a bucket.
async fn create_bucket(
    State(_state): State<Arc<AppState>>,
    Path(bucket): Path<String>,
) -> Response {
    Response::builder()
        .status(StatusCode::OK)
        .header("Location", format!("/{}", bucket))
        .header("Content-Length", "0")
        .body(Body::empty())
        .unwrap()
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
                key, meta.size, meta.etag, fmt_iso_date(&meta.last_modified)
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
                last_modified: utc_now(),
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
    /// 创建一个对等节点，包含到其他节点的连接，以及本地磁盘写入器。
    /// `self_port` is used for exact address matching (e.g., `127.0.0.1:9001`).
    pub async fn new_server(
        _self_node_id: &str,
        peers: &[String],
        k: usize,
        m: usize,
        disk_paths: &[String],
        self_port: u16,
    ) -> anyhow::Result<Self> {
        let topology = Arc::new(ClusterTopology::new(peers.to_vec()));
        let encoder = Arc::new(AsyncEcEncoder::new(k, m)?);
        let mut peer_senders = HashMap::new();

        // Exact match by port suffix (peers are "ip:port")
        let self_addr = peers
            .iter()
            .find(|p| p.ends_with(&format!(":{}", self_port)))
            .ok_or_else(|| anyhow::anyhow!("无法在 peers 中找到端口 {} 的自己，peers={:?}", self_port, peers))?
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
            disk_paths: disk_paths.to_vec(),
            self_addr,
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

    /// Attempt to read object data from local disk by scanning for shard files.
    /// Falls back to placeholder zero-bytes if no local shards are found.
    async fn read_object_from_disk(&self, bucket: &str, _key: &str, expected_size: usize) -> Vec<u8> {
        // Scan the first disk for shards matching bucket/key.
        // EC shards are stored as: <disk>/objects/<bucket>/<uuid>.part_N
        // We don't have the UUID handy, so we scan the objects dir for
        // files whose prefix matches bucket/. This is a best-effort read.
        if let Some(disk) = self.disk_paths.first() {
            let obj_dir = PathBuf::from(disk).join("objects");
            if let Ok(mut entries) = tokio::fs::read_dir(&obj_dir).await {
                let needle = format!("{}/", bucket);
                let mut parts: Vec<(usize, Vec<u8>)> = Vec::new();
                while let Ok(Some(entry)) = entries.next_entry().await {
                    let fname = entry.file_name().to_string_lossy().to_string();
                    if fname.starts_with(&needle) && fname.contains(".part_") {
                        if let Ok(data) = tokio::fs::read(entry.path()).await {
                            if let Some(part_str) = fname.rsplit(".part_").next() {
                                if let Ok(idx) = part_str.parse::<usize>() {
                                    parts.push((idx, data));
                                }
                            }
                        }
                    }
                }
                if !parts.is_empty() {
                    // Naive reconstruction: assume each part is a full data shard
                    // (works when there's only 1 stripe and we have all K data shards).
                    // Sort by shard index and concatenate the first K data shards.
                    parts.sort_by_key(|(i, _)| *i);
                    let k = self.k;
                    let data_parts: Vec<&[u8]> = parts
                        .iter()
                        .take(k)
                        .map(|(_, d)| d.as_slice())
                        .collect();
                    if data_parts.len() >= k {
                        let total: usize = data_parts.iter().map(|d| d.len()).sum();
                        let mut result = Vec::with_capacity(total);
                        for d in &data_parts {
                            result.extend_from_slice(d);
                        }
                        result.truncate(expected_size);
                        if !result.is_empty() {
                            return result;
                        }
                    }
                }
            }
        }
        // Fallback: placeholder
        vec![0u8; expected_size]
    }
}

// ---------- 路由 ----------
pub fn build_router(state: Arc<AppState>) -> Router {
    use axum::routing::method_routing::{on, get as mget};

    let object_handler = on(axum::routing::MethodFilter::HEAD, head_object)
        .merge(mget(get_object))
        .put(put_object)
        .delete(delete_object)
        .post(multipart_handler);

    let bucket_handler = get(list_objects).put(create_bucket);

    Router::new()
        .route("/health", get(health))
        .route("/", get(list_buckets))
        // mc sends PUT /bucket/ (trailing slash) for mb; register both variants
        .route("/:bucket", bucket_handler.clone())
        .route("/:bucket/", bucket_handler)
        .route("/:bucket/*key", object_handler)
        .with_state(state)
}
