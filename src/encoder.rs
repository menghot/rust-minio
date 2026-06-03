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
