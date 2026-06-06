use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;
use axum::{
    body::Body,
    extract::{Path, Query, State},
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get},
    Router,
};
use bytes::Bytes;
use futures::stream::Stream;
use futures::StreamExt;
use tokio::sync::{mpsc, RwLock};
use md5::{Md5, Digest};
use crate::decoder::decode_body_stream;
use crate::cluster::ClusterTopology;
use crate::encoder::AsyncEcEncoder;
use crate::dispatcher;
use crate::xl_meta::XlMeta;
use std::path::PathBuf;

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct ObjectMeta {
    pub obj_id: String,
    pub size: u64,
    pub etag: String,
    pub content_type: String,
    pub last_modified: chrono::DateTime<chrono::Utc>,
}

#[derive(Clone, Debug)]
pub struct MultipartUpload {
    pub obj_id: String,        // shared obj_id for all parts
    pub bucket: String,
    pub key: String,
    pub parts: Vec<MultipartPart>,
}

#[derive(Clone, Debug)]
#[allow(dead_code)]
pub struct MultipartPart {
    pub part_number: usize,
    pub size: u64,
    pub etag: String,
    pub data: Vec<u8>,  // retained for metadata; actual streaming uses append
}

pub struct AppState {
    pub topology: Arc<ClusterTopology>,
    pub encoder: Arc<AsyncEcEncoder>,
    pub peer_senders: HashMap<String, mpsc::Sender<dispatcher::ShardRequest>>,
    pub metadata: RwLock<HashMap<String, ObjectMeta>>,
    pub multipart_uploads: RwLock<HashMap<String, MultipartUpload>>,
    pub k: usize,
    pub m: usize,
    pub min_quorum: usize,
    pub disk_paths: Vec<String>,
    #[allow(dead_code)]
    pub self_addr: String,
}

fn object_key(bucket: &str, key: &str) -> String {
    format!("{}/{}", bucket, key)
}
fn utc_now() -> chrono::DateTime<chrono::Utc> { chrono::Utc::now() }
fn fmt_http_date(dt: &chrono::DateTime<chrono::Utc>) -> String {
    dt.format("%a, %d %b %Y %H:%M:%S GMT").to_string()
}
fn fmt_iso_date(dt: &chrono::DateTime<chrono::Utc>) -> String {
    dt.format("%Y-%m-%dT%H:%M:%S.000Z").to_string()
}

/// Helper to build a response without panicking on builder errors.
fn xml_resp(status: StatusCode, body: String) -> Response {
    Response::builder().status(status)
        .header(header::CONTENT_TYPE, "application/xml")
        .body(Body::from(body)).unwrap_or_else(|_| {
        Response::builder().status(StatusCode::INTERNAL_SERVER_ERROR)
            .body(Body::from("response builder error")).unwrap()
    })
}
fn empty_resp(status: StatusCode) -> Response {
    Response::builder().status(status).body(Body::empty()).unwrap()
}

// ── Handlers ────────────────────────────────────────────

async fn put_object(
    State(state): State<Arc<AppState>>,
    Path((bucket, key)): Path<(String, String)>,
    Query(params): Query<HashMap<String, String>>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    let ct = headers.get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/octet-stream").to_string();

    // Multipart part upload – stream directly to obj_id
    if let (Some(upload_id), Some(part_str)) = (params.get("uploadId"), params.get("partNumber")) {
        let part_number: usize = part_str.parse().unwrap_or(0);
        // Fetch the shared obj_id for this upload
        let obj_id = {
            let uploads = state.multipart_uploads.read().await;
            uploads.get(upload_id).map(|u| u.obj_id.clone())
        };
        let obj_id = match obj_id {
            Some(id) => id,
            None => return xml_resp(StatusCode::NOT_FOUND,
                                    "<Error><Code>NoSuchUpload</Code></Error>".into()),
        };

        // Stream the part body, decode AWS chunked if present
        let stream = Box::pin(decode_body_stream(body));
        let (part_size, etag) = match state.append_object_stream(&bucket, &obj_id, stream, &ct).await {
            Ok(v) => v,
            Err(e) => return xml_resp(StatusCode::INTERNAL_SERVER_ERROR,
                                      format!("<Error><Code>InternalError</Code><Message>{}</Message></Error>", e)),
        };

        let mut uploads = state.multipart_uploads.write().await;
        if let Some(upload) = uploads.get_mut(upload_id) {
            upload.parts.push(MultipartPart {
                part_number,
                size: part_size,
                etag: etag.clone(),
                data: vec![],  // no need to buffer data
            });
        }
        return Response::builder().status(StatusCode::OK).header("ETag", etag).body(Body::empty()).unwrap();
    }

    // Streaming zero-copy: decode AWS chunked framing (if any) and
    // encode/dispatch stripe-by-stripe without buffering the full file.
    let stream = Box::pin(decode_body_stream(body));
    match state.store_object_streaming(&bucket, &key, stream, &ct).await {
        Ok((size, etag, obj_id)) => {
            let s3_key = object_key(&bucket, &key);
            state.write_final_xl_meta(&bucket, &obj_id, &s3_key, size, &etag, &ct).await;
            let meta = ObjectMeta { obj_id, size, etag: etag.clone(), content_type: ct, last_modified: utc_now() };
            state.metadata.write().await.insert(s3_key, meta);
            Response::builder().status(StatusCode::OK).header("ETag", &etag)
                .header("Content-Length", "0").body(Body::empty()).unwrap()
        }
        Err(e) => xml_resp(StatusCode::INTERNAL_SERVER_ERROR,
                           format!("<Error><Code>InternalError</Code><Message>{}</Message></Error>", e)),
    }
}

async fn get_object(
    State(state): State<Arc<AppState>>,
    Path((bucket, key)): Path<(String, String)>,
) -> Response {
    if let Some(m) = state.metadata.read().await.get(&object_key(&bucket, &key)).cloned() {
        let body = state.read_object_by_obj_id(&bucket, &m.obj_id, m.size as usize).await;
        Response::builder().status(StatusCode::OK)
            .header(header::CONTENT_TYPE, &m.content_type)
            .header("ETag", &m.etag).header("Content-Length", m.size.to_string())
            .header("Last-Modified", fmt_http_date(&m.last_modified))
            .body(Body::from(body)).unwrap()
    } else {
        xml_resp(StatusCode::NOT_FOUND, "<Error><Code>NoSuchKey</Code></Error>".into())
    }
}

async fn head_object(
    State(state): State<Arc<AppState>>,
    Path((bucket, key)): Path<(String, String)>,
) -> Response {
    if let Some(m) = state.metadata.read().await.get(&object_key(&bucket, &key)).cloned() {
        Response::builder().status(StatusCode::OK)
            .header(header::CONTENT_TYPE, &m.content_type)
            .header("ETag", &m.etag).header("Content-Length", m.size.to_string())
            .header("Last-Modified", fmt_http_date(&m.last_modified))
            .body(Body::empty()).unwrap()
    } else {
        empty_resp(StatusCode::NOT_FOUND)
    }
}

async fn list_buckets(State(state): State<Arc<AppState>>) -> Response {
    let meta = state.metadata.read().await;
    let mut buckets: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
    for key in meta.keys() { if let Some(idx) = key.find('/') { buckets.insert(key[..idx].to_string()); } }
    let owner_id = "minioadmin";
    let now = fmt_iso_date(&utc_now());
    let mut xml = format!("<ListAllMyBucketsResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Owner><ID>{}</ID><DisplayName>{}</DisplayName></Owner><Buckets>", owner_id, owner_id);
    for b in &buckets {
        xml.push_str(&format!("<Bucket><Name>{}</Name><CreationDate>{}</CreationDate></Bucket>", b, now));
    }
    xml.push_str("</Buckets></ListAllMyBucketsResult>");
    xml_resp(StatusCode::OK, xml)
}

async fn create_bucket(State(_state): State<Arc<AppState>>, Path(bucket): Path<String>) -> Response {
    Response::builder().status(StatusCode::OK)
        .header("Location", format!("/{}", bucket)).header("Content-Length", "0")
        .body(Body::empty()).unwrap()
}

async fn delete_object(
    State(state): State<Arc<AppState>>, Path((bucket, key)): Path<(String, String)>,
) -> impl IntoResponse {
    state.metadata.write().await.remove(&object_key(&bucket, &key));
    StatusCode::NO_CONTENT
}

async fn list_objects(
    State(state): State<Arc<AppState>>, Path(bucket): Path<String>,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    let prefix = params.get("prefix").cloned().unwrap_or_default();
    let meta = state.metadata.read().await;
    let bucket_prefix = format!("{}/", bucket); let bp_len = bucket_prefix.len();
    let mut keys: Vec<String> = meta.keys()
        .filter(|k| k.starts_with(&bucket_prefix) && k[bp_len..].starts_with(&prefix))
        .map(|k| k[bp_len..].to_string()).collect();
    keys.sort();
    let mut xml = format!("<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Name>{}</Name><Prefix>{}</Prefix><IsTruncated>false</IsTruncated>", bucket, prefix);
    for key in keys {
        if let Some(m) = meta.get(&format!("{}/{}", bucket, key)) {
            xml.push_str(&format!("<Contents><Key>{}</Key><Size>{}</Size><ETag>{}</ETag><LastModified>{}</LastModified></Contents>",
                                  key, m.size, m.etag, fmt_iso_date(&m.last_modified)));
        }
    }
    xml.push_str("</ListBucketResult>");
    xml_resp(StatusCode::OK, xml)
}

async fn multipart_handler(
    State(state): State<Arc<AppState>>, Path((bucket, key)): Path<(String, String)>,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    if params.contains_key("uploads") && params.len() == 1 {
        let upload_id = uuid::Uuid::new_v4().to_string();
        let obj_id = uuid::Uuid::new_v4().to_string();
        state.multipart_uploads.write().await.insert(upload_id.clone(), MultipartUpload {
            obj_id, bucket: bucket.clone(), key: key.clone(), parts: Vec::new() });
        return xml_resp(StatusCode::OK, format!(
            "<InitiateMultipartUploadResult><Bucket>{}</Bucket><Key>{}</Key><UploadId>{}</UploadId></InitiateMultipartUploadResult>",
            bucket, key, upload_id));
    }
    if let Some(upload_id) = params.get("uploadId").cloned() {
        // Complete multipart upload – assemble all parts (which have been streamed to disk already)
        // We no longer need to handle individual part uploads here because put_object handles them.
        let mut uploads = state.multipart_uploads.write().await;
        if let Some(mut upload) = uploads.remove(&upload_id) {
            upload.parts.sort_by_key(|p| p.part_number);
            drop(uploads); // release lock before heavy IO

            let obj_id = upload.obj_id.clone();
            let bucket = upload.bucket.clone();
            let key = upload.key.clone();

            // For completion we simply write the final xl.meta with aggregated metadata.
            // The actual data was already streamed to shards during part uploads, so
            // we only need to update the metadata record.
            let total_size: u64 = upload.parts.iter().map(|p| p.size).sum();
            let hasher = Md5::new();
            // We do not have the data to compute the final etag; a real implementation would
            // read back and compute, or store per‑part etags and combine. Here we just
            // produce a placeholder. In practice you'd merge the data and recompute.
            let etag = format!("{:x}", hasher.finalize()); // placeholder

            let s3_key = object_key(&bucket, &key);
            state.write_final_xl_meta(&bucket, &obj_id, &s3_key, total_size, &etag, &"application/octet-stream").await;
            let meta = ObjectMeta {
                obj_id: obj_id.clone(),
                size: total_size,
                etag: etag.clone(),
                content_type: "application/octet-stream".into(),
                last_modified: utc_now(),
            };
            state.metadata.write().await.insert(s3_key, meta);
            return xml_resp(StatusCode::OK, format!(
                "<CompleteMultipartUploadResult><Bucket>{}</Bucket><Key>{}</Key><ETag>{}</ETag></CompleteMultipartUploadResult>",
                bucket, key, etag));
        }
    }
    empty_resp(StatusCode::NO_CONTENT)
}

async fn health() -> impl IntoResponse { StatusCode::OK }

// ── AppState logic ──────────────────────────────────────

impl AppState {
    pub async fn new_server(
        _self_node_id: &str, peers: &[String], k: usize, m: usize,
        disk_paths: &[String], self_port: u16,
    ) -> anyhow::Result<Self> {
        let topology = Arc::new(ClusterTopology::new(peers.to_vec()));
        let encoder = Arc::new(AsyncEcEncoder::new(k, m)?);
        let mut peer_senders = HashMap::new();

        let self_addr = peers.iter()
            .find(|p| p.ends_with(&format!(":{}", self_port)))
            .ok_or_else(|| anyhow::anyhow!("无法在 peers 中找到端口 {} 的自己", self_port))?.clone();

        for addr in peers {
            if addr == &self_addr { continue; }
            let mut retries = 0;
            let tx = loop {
                match dispatcher::spawn_node_sender(addr.clone()).await {
                    Ok(tx) => break tx,
                    Err(e) if retries < 10 => {
                        retries += 1;
                        eprintln!("连接 {} 失败 ({}/10): {}，重试...", addr, retries, e);
                        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
                    }
                    Err(e) => anyhow::bail!("无法连接 {} (已重试{}次): {}", addr, retries, e),
                }
            };
            peer_senders.insert(addr.clone(), tx);
        }

        // Local writer task with XL format
        let disks = disk_paths.to_vec();
        let (local_tx, mut local_rx) = mpsc::channel::<dispatcher::ShardRequest>(256);
        tokio::spawn(async move {
            while let Some(req) = local_rx.recv().await {
                let disk = &disks[0];
                let (bucket, obj_id) = match req.object_id.split_once('/') {
                    Some((b, o)) => (b, o),
                    None => { let _ = req.reply.send(Err(anyhow::anyhow!("bad obj_id"))); continue; }
                };
                let obj_dir = PathBuf::from(disk).join(bucket).join(obj_id);
                if let Err(e) = tokio::fs::create_dir_all(&obj_dir).await {
                    eprintln!("本地写入: mkdir失败: {}", e);
                    let _ = req.reply.send(Err(anyhow::anyhow!("mkdir: {}", e))); continue;
                }
                let part_path = obj_dir.join(format!("part.{}", req.shard_index));
                // APPEND: each stripe appends to part.N (not overwrite)
                let wr = async {
                    let mut f = tokio::fs::OpenOptions::new().create(true).append(true).open(&part_path).await?;
                    tokio::io::AsyncWriteExt::write_all(&mut f, &req.data).await?;
                    Ok::<_, anyhow::Error>(())
                }.await;
                if let Err(e) = wr {
                    eprintln!("本地写入: 写分片失败: {}", e);
                    let _ = req.reply.send(Err(anyhow::anyhow!("write shard: {}", e))); continue;
                }
                if let Some(ref meta_json) = req.xl_meta_json {
                    let meta_path = obj_dir.join("xl.meta");
                    if let Err(e) = tokio::fs::write(&meta_path, meta_json).await {
                        eprintln!("本地写入: xl.meta写失败: {}", e);
                    }
                }
                let _ = req.reply.send(Ok(()));
            }
        });
        peer_senders.insert(self_addr.clone(), local_tx);

        let metadata = Self::load_metadata_from_disk(disk_paths);

        Ok(Self { topology, encoder, peer_senders,
            metadata: RwLock::new(metadata),
            multipart_uploads: RwLock::new(HashMap::new()),
            k, m, min_quorum: k+1, disk_paths: disk_paths.to_vec(), self_addr })
    }

    fn load_metadata_from_disk(disk_paths: &[String]) -> HashMap<String, ObjectMeta> {
        let mut map = HashMap::new();
        for disk in disk_paths {
            let root = PathBuf::from(disk);
            if let Ok(bucket_entries) = std::fs::read_dir(&root) {
                for bucket_entry in bucket_entries.flatten() {
                    let bucket_path = bucket_entry.path();
                    if !bucket_path.is_dir() { continue; }
                    let bucket = bucket_entry.file_name().to_string_lossy().to_string();
                    if bucket.starts_with('.') { continue; }
                    if let Ok(obj_entries) = std::fs::read_dir(&bucket_path) {
                        for obj_entry in obj_entries.flatten() {
                            if !obj_entry.path().is_dir() { continue; }
                            let meta_path = obj_entry.path().join("xl.meta");
                            if let Ok(meta_bytes) = std::fs::read(&meta_path) {
                                if let Ok(xl) = XlMeta::from_json_bytes(&meta_bytes) {
                                    let key = if xl.s3_key.is_empty() { object_key(&bucket, &xl.obj_id) } else { xl.s3_key.clone() };
                                    map.insert(key, ObjectMeta {
                                        obj_id: xl.obj_id.clone(), size: xl.stat.size,
                                        etag: xl.stat.etag.clone(), content_type: xl.stat.content_type,
                                        last_modified: chrono::Utc::now(),
                                    });
                                    println!("从磁盘加载: {}/{} ({} bytes)", bucket, xl.obj_id, xl.stat.size);
                                }
                            }
                        }
                    }
                }
            }
        }
        if !map.is_empty() { println!("从磁盘加载了 {} 个对象的元数据", map.len()); }
        map
    }

    /// Stream data into an EXISTING obj_id directory (for multipart parts).
    /// Encodes and dispatches stripe-by-stripe, appending to part.N files.
    async fn append_object_stream(
        &self, bucket: &str, obj_id: &str,
        mut stream: impl Stream<Item = anyhow::Result<Bytes>> + Unpin,
        content_type: &str,
    ) -> anyhow::Result<(u64, String)> {
        let shard_size: usize = 64 * 1024;
        let stripe_size = self.k * shard_size;
        let (tx_d, mut rx_d) = mpsc::channel::<(Vec<Bytes>, Vec<u8>)>(4);
        let (tx_e, mut rx_e) = mpsc::channel::<anyhow::Error>(1);
        let d_oid = obj_id.to_string(); let d_bkt = bucket.to_string();
        let (c_oid, c_bkt) = (d_oid.clone(), d_bkt.clone());
        let d_topo = self.topology.clone(); let d_snd = self.peer_senders.clone();
        let d_k = self.k; let d_m = self.m; let d_q = self.min_quorum;

        let h = tokio::spawn(async move {
            while let Some((shards, meta_json)) = rx_d.recv().await {
                let targets = match d_topo.select_addrs(&c_oid, d_k+d_m) {
                    Ok(t) => t,
                    Err(e) => { let _ = tx_e.try_send(anyhow::anyhow!("{}", e)); return; }
                };
                let ow = format!("{}/{}", c_bkt, c_oid);
                let snd: Vec<_> = targets.iter().map(|a| d_snd.get(a).cloned().expect("snd")).collect();
                if let Err(e) = dispatcher::dispatch_with_quorum(ow, shards, &snd, d_q, Some(meta_json)).await {
                    let _ = tx_e.try_send(anyhow::anyhow!("{}", e)); return;
                }
            }
        });

        let mut hasher = Md5::new();
        let mut total = 0u64;
        let mut buf: Vec<u8> = Vec::with_capacity(stripe_size);
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|e| anyhow::anyhow!("body: {}", e))?;
            hasher.update(&chunk); total += chunk.len() as u64;
            buf.extend_from_slice(&chunk);
            while buf.len() >= stripe_size {
                let shards = self.encoder.encode_stripe(buf.drain(..stripe_size).collect()).await?;
                // We don't know the final total size yet, so we pass 0. That's acceptable for partial metadata.
                let xl = XlMeta::new(d_oid.clone(), String::new(), 0, String::new(), content_type.to_string(),
                                     chrono::Utc::now().to_rfc3339(), self.k, self.m, shard_size, (0..(self.k+self.m)).collect());
                tx_d.send((shards, xl.to_json_bytes())).await?;
            }
        }
        if !buf.is_empty() {
            let shards = self.encoder.encode_stripe(buf).await?;
            let xl = XlMeta::new(d_oid.clone(), String::new(), 0, String::new(), content_type.to_string(),
                                 chrono::Utc::now().to_rfc3339(), self.k, self.m, shard_size, (0..(self.k+self.m)).collect());
            tx_d.send((shards, xl.to_json_bytes())).await?;
        }
        drop(tx_d); h.await?;
        if let Ok(e) = rx_e.try_recv() { anyhow::bail!("{}", e); }
        Ok((total, format!("{:x}", hasher.finalize())))
    }

    /// Streaming upload with zero-copy `Bytes`. Accepts any `Stream<Bytes>`
    /// (plain HTTP body or AWS-chunked-decoded stream).
    async fn store_object_streaming(
        &self, bucket: &str, _key: &str,
        mut stream: impl Stream<Item = anyhow::Result<Bytes>> + Unpin,
        content_type: &str,
    ) -> anyhow::Result<(u64, String, String)> {
        let obj_id = uuid::Uuid::new_v4().to_string();
        let shard_size: usize = 64 * 1024;
        let stripe_size = self.k * shard_size;

        let (tx_dispatch, mut rx_dispatch) = mpsc::channel::<(usize, Vec<Bytes>, Vec<u8>)>(4);
        let (tx_err, mut rx_err) = mpsc::channel::<anyhow::Error>(1);

        let d_obj_id = obj_id.clone();
        let d_bucket = bucket.to_string();
        let d_topology = self.topology.clone();
        let d_senders = self.peer_senders.clone();
        let d_k = self.k; let d_m = self.m; let d_quorum = self.min_quorum;

        let dispatch_handle = tokio::spawn(async move {
            while let Some((stripe_idx, shards, meta_json)) = rx_dispatch.recv().await {
                let targets = match d_topology.select_addrs(&d_obj_id, d_k + d_m) {
                    Ok(t) => t,
                    Err(e) => { let _ = tx_err.try_send(anyhow::anyhow!("select_nodes: {}", e)); return; }
                };
                let obj_with = format!("{}/{}", d_bucket, d_obj_id);
                let senders: Vec<_> = targets.iter().map(|a| d_senders.get(a).cloned().expect("missing sender")).collect();
                match dispatcher::dispatch_with_quorum(obj_with, shards, &senders, d_quorum, Some(meta_json)).await {
                    Ok(r) => println!("Stripe {} 成功: {}/{}", stripe_idx, r.success_count, r.total_count),
                    Err(e) => { let _ = tx_err.try_send(anyhow::anyhow!("dispatch stripe {}: {}", stripe_idx, e)); return; }
                }
            }
        });

        let mut etag_hasher = Md5::new();
        let mut total_size: u64 = 0;
        let mut stripe_idx: usize = 0;
        let mut buf: Vec<u8> = Vec::with_capacity(stripe_size);

        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|e| anyhow::anyhow!("body read: {}", e))?;
            etag_hasher.update(&chunk);
            total_size += chunk.len() as u64;
            buf.extend_from_slice(&chunk);
            while buf.len() >= stripe_size {
                let stripe_data: Vec<u8> = buf.drain(..stripe_size).collect();
                let shards = self.encoder.encode_stripe(stripe_data).await?;
                let s3_key = object_key(bucket, _key);
                // Use total_size = 0 here because we don't know the final size yet.
                // The final xl.meta will be written by write_final_xl_meta with the correct size.
                let xl_meta = XlMeta::new(obj_id.clone(), s3_key, 0, String::new(), content_type.to_string(),
                                          chrono::Utc::now().to_rfc3339(), self.k, self.m, shard_size, (0..(self.k+self.m)).collect());
                let meta_json = xl_meta.to_json_bytes();
                if tx_dispatch.send((stripe_idx, shards, meta_json)).await.is_err() {
                    anyhow::bail!("dispatch channel closed");
                }
                stripe_idx += 1;
            }
        }
        if !buf.is_empty() {
            let shards = self.encoder.encode_stripe(buf).await?;
            let s3_key = object_key(bucket, _key);
            let xl_meta = XlMeta::new(obj_id.clone(), s3_key, 0, String::new(), content_type.to_string(),
                                      chrono::Utc::now().to_rfc3339(), self.k, self.m, shard_size, (0..(self.k+self.m)).collect());
            tx_dispatch.send((stripe_idx, shards, xl_meta.to_json_bytes())).await?;
        }

        drop(tx_dispatch);
        dispatch_handle.await?;
        if let Ok(err) = rx_err.try_recv() { anyhow::bail!("pipeline error: {}", err); }

        let etag = format!("{:x}", etag_hasher.finalize());
        Ok((total_size, etag, obj_id))
    }

    async fn write_final_xl_meta(&self, bucket: &str, obj_id: &str, s3_key: &str, size: u64, etag: &str, content_type: &str) {
        let meta = XlMeta::new(obj_id.to_string(), s3_key.to_string(), size, etag.to_string(), content_type.to_string(),
                               chrono::Utc::now().to_rfc3339(), self.k, self.m, 64*1024, (0..(self.k+self.m)).collect());
        let json = match serde_json::to_vec_pretty(&meta) {
            Ok(j) => j,
            Err(e) => { eprintln!("write_final: serialize: {}", e); return; }
        };
        // Write to all local disks for redundancy
        for disk in &self.disk_paths {
            let obj_dir = PathBuf::from(disk).join(bucket).join(obj_id);
            if let Err(e) = tokio::fs::create_dir_all(&obj_dir).await {
                eprintln!("write_final_xl_meta: mkdir {} failed: {}", obj_dir.display(), e);
                continue;
            }
            if let Err(e) = tokio::fs::write(obj_dir.join("xl.meta"), &json).await {
                eprintln!("write_final: {}: {}", obj_dir.display(), e);
            }
        }
    }

    async fn read_object_by_obj_id(&self, bucket: &str, obj_id: &str, expected_size: usize) -> Vec<u8> {
        let t0 = Instant::now();
        let total_shards = self.k + self.m;
        let mut all_shards: Vec<Option<Vec<u8>>> = vec![None; total_shards];
        let mut meta_opt: Option<XlMeta> = None;

        for disk in &self.disk_paths {
            let obj_dir = PathBuf::from(disk).join(bucket).join(obj_id);
            if meta_opt.is_none() {
                if let Ok(d) = tokio::fs::read(obj_dir.join("xl.meta")).await {
                    meta_opt = XlMeta::from_json_bytes(&d).ok();
                }
            }
            for i in 0..total_shards {
                if all_shards[i].is_some() { continue; }
                if let Ok(data) = tokio::fs::read(obj_dir.join(format!("part.{}", i))).await {
                    if !data.is_empty() { all_shards[i] = Some(data); }
                }
            }
        }

        let k = meta_opt.as_ref().map(|m| m.erasure.data).unwrap_or(self.k);
        let m = meta_opt.as_ref().map(|m| m.erasure.parity).unwrap_or(self.m);
        let present: Vec<usize> = all_shards.iter().enumerate().filter(|(_,s)| s.is_some()).map(|(i,_)| i).collect();
        if present.len() < k { println!("[perf] read_obj: NOT_FOUND present={}/{} {:.0}ms", present.len(), k, t0.elapsed().as_secs_f64()*1000.0); return vec![]; }

        let size = meta_opt.as_ref().map(|m| m.stat.size as usize).unwrap_or(expected_size);

        // K=1 shortcut: any shard IS the data
        if k == 1 {
            if let Some(ref data) = all_shards[present[0]] {
                let mut r = data.clone(); r.truncate(size); if !r.is_empty() { println!("[perf] read_obj: k1_shortcut size={:.1}MB total={:.0}ms", size as f64/1_048_576.0, t0.elapsed().as_secs_f64()*1000.0); return r; }
            }
        }

        // Interleave stripe-by-stripe: each part.N = [s0_shardN, s1_shardN, ...]
        // Must reconstruct: s0_shard0+s0_shard1 + s1_shard0+s1_shard1 + ...
        if (0..k).all(|i| all_shards[i].is_some()) {
            let block = meta_opt.as_ref().map(|m| m.erasure.block_size).unwrap_or(64*1024);
            let shard_len = all_shards[0].as_ref().unwrap().len();
            let full = shard_len / block;
            let rem = shard_len % block;
            let mut r = Vec::with_capacity(size);
            for si in 0..full {
                for di in 0..k {
                    let s = si * block;
                    r.extend_from_slice(&all_shards[di].as_ref().unwrap()[s..s+block]);
                }
            }
            if rem > 0 {
                for di in 0..k {
                    let s = full * block;
                    if let Some(ref d) = all_shards[di] {
                        if s < d.len() {
                            r.extend_from_slice(&d[s..std::cmp::min(s+rem, d.len())]);
                        }
                    }
                }
            }
            r.truncate(size);
            if !r.is_empty() { println!("[perf] read_obj: interleave size={:.1}MB total={:.0}ms", size as f64/1_048_576.0, t0.elapsed().as_secs_f64()*1000.0); return r; }
        }

        // EC decode when some data shards missing
        let t_ec = Instant::now();
        if let Ok(data) = crate::encoder::decode_stripe(&all_shards, k, m, size).await {
            if !data.is_empty() { println!("[perf] read_obj: ec_decode={:.0}ms total={:.0}ms", t_ec.elapsed().as_secs_f64()*1000.0, t0.elapsed().as_secs_f64()*1000.0); return data; }
        }
        println!("[perf] read_obj: size={:.1}MB total={:.0}ms",
                 expected_size as f64 / 1_048_576.0, t0.elapsed().as_secs_f64()*1000.0);
        vec![]
    }
}

// ── Router ──────────────────────────────────────────────

pub fn build_router(state: Arc<AppState>) -> Router {
    use axum::extract::DefaultBodyLimit;
    use axum::routing::method_routing::{on, get as mget};

    let object_handler = on(axum::routing::MethodFilter::HEAD, head_object)
        .merge(mget(get_object)).put(put_object).delete(delete_object).post(multipart_handler);
    let bucket_handler = get(list_objects).put(create_bucket);

    Router::new()
        .route("/health", get(health))
        .route("/", get(list_buckets))
        .route("/:bucket", bucket_handler.clone())
        .route("/:bucket/", bucket_handler)
        .route("/:bucket/*key", object_handler)
        .with_state(state)
        .layer(DefaultBodyLimit::disable())
}