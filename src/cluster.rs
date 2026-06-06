pub struct ClusterTopology {
    nodes: Vec<String>,
}

impl ClusterTopology {
    pub fn new(nodes: Vec<String>) -> Self {
        Self { nodes }
    }

    /// Select `n` **unique** node addresses deterministically from the cluster.
    ///
    /// Uses a deterministic hash of `object_id` as the starting point and
    /// walks the ring, picking unique nodes until `n` are selected.
    ///
    /// # Errors
    ///
    /// Returns an error when `n > nodes.len()` — this is a hard requirement
    /// of the failure-domain isolation principle: every shard of an object
    /// MUST reside on a different physical node.  Silently wrapping around
    /// would place multiple shards on the same machine and defeat the
    /// purpose of erasure coding.
    pub fn select_nodes(&self, object_id: &str, n: usize) -> anyhow::Result<Vec<String>> {
        if n > self.nodes.len() {
            anyhow::bail!(
                "无法为对象 {} 选择 {} 个唯一节点（集群仅有 {} 个节点）。\
                 请增加节点数或将 K+M 调整至 <= 节点数。",
                object_id,
                n,
                self.nodes.len()
            );
        }

        use std::collections::HashSet;

        let seed = hash(object_id) as usize;
        let mut selected = Vec::with_capacity(n);
        let mut used_indices = HashSet::new();
        let mut cursor = seed % self.nodes.len();

        while selected.len() < n {
            if !used_indices.contains(&cursor) {
                selected.push(self.nodes[cursor].clone());
                used_indices.insert(cursor);
            }
            cursor = (cursor + 1) % self.nodes.len();
        }

        Ok(selected)
    }
}

fn hash(s: &str) -> u64 {
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};
    let mut hasher = DefaultHasher::new();
    s.hash(&mut hasher);
    hasher.finish()
}
