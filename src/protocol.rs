use serde::{Serialize, Deserialize};

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct ShardFrame {
    pub object_id: String,
    pub shard_index: usize,
    pub is_parity: bool,
}

impl ShardFrame {
    pub fn serialized_size_hint() -> usize {
        bincode::serialize(&Self {
            object_id: "a".repeat(32),
            shard_index: 0,
            is_parity: false,
        })
        .unwrap()
        .len()
    }
}
