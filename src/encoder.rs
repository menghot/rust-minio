use reed_solomon_erasure::galois_8::ReedSolomon;
use tokio::sync::oneshot;
use bytes::Bytes;

pub struct AsyncEcEncoder {
    encoder: ReedSolomon,
    k: usize,
    m: usize,
}

impl AsyncEcEncoder {
    pub fn new(k: usize, m: usize) -> anyhow::Result<Self> {
        Ok(Self {
            encoder: ReedSolomon::new(k, m)?,
            k,
            m,
        })
    }

    pub async fn encode_stripe(&self, mut stripe_data: Vec<u8>) -> anyhow::Result<Vec<Bytes>> {
        let k = self.k;
        let m = self.m;
        let encoder_clone = self.encoder.clone();

        let (tx, rx) = oneshot::channel();

        rayon::spawn(move || {
            let rem = stripe_data.len() % k;
            if rem != 0 {
                stripe_data.resize(stripe_data.len() + k - rem, 0);
            }

            let shard_size = stripe_data.len() / k;
            let mut shards: Vec<Vec<u8>> = (0..k)
                .map(|i| stripe_data[i * shard_size..(i + 1) * shard_size].to_vec())
                .collect();

            for _ in 0..m {
                shards.push(vec![0u8; shard_size]);
            }

            encoder_clone.encode(&mut shards).expect("EC 编码失败");

            let result: Vec<Bytes> = shards.into_iter().map(Bytes::from).collect();
            let _ = tx.send(result);
        });

        Ok(rx.await?)
    }
}

/// Reconstruct original data from available shards using Reed-Solomon decoding.
///
/// `shards` is a Vec of Option<Vec<u8>> where Some(shard) means the shard is
/// available and None means it is missing (erasure).  At least K shards must
/// be present.  The result is truncated to `original_size` bytes (removing
/// any padding that was added during encoding).
///
/// This function runs on the rayon thread pool to avoid blocking the async
/// runtime.
pub async fn decode_stripe(
    shards: &[Option<Vec<u8>>],
    k: usize,
    m: usize,
    original_size: usize,
) -> anyhow::Result<Vec<u8>> {
    let mut owned: Vec<Option<Vec<u8>>> = shards.iter().map(|s| s.clone()).collect();
    let (tx, rx) = oneshot::channel();

    rayon::spawn(move || {
        let encoder = ReedSolomon::new(k, m).expect("ReedSolomon 创建失败");
        encoder.reconstruct(&mut owned).expect("EC 解码失败");
        // Reconstruct data: concatenate the first K (data) shards
        let total: usize = owned.iter()
            .take(k)
            .filter_map(|s| s.as_ref())
            .map(|s| s.len())
            .sum();
        let mut result = Vec::with_capacity(total);
        for s in owned.iter().take(k) {
            if let Some(ref data) = s {
                result.extend_from_slice(data);
            }
        }
        result.truncate(original_size);
        let _ = tx.send(result);
    });

    Ok(rx.await?)
}
