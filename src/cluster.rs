pub struct ClusterTopology {
    nodes: Vec<String>,
}

impl ClusterTopology {
    pub fn new(nodes: Vec<String>) -> Self {
        Self { nodes }
    }

    /// Select `n` node addresses deterministically from the cluster.
    ///
    /// When `n <= nodes.len()`, returns unique nodes (no duplicates) using
    /// a deterministic hash of `object_id` as the starting point.
    ///
    /// When `n > nodes.len()`, wraps around to produce `n` entries, reusing
    /// nodes. This allows testing with K+M > cluster size (e.g., 1-node
    /// cluster with K=2, M=1).
    pub fn select_nodes(&self, object_id: &str, n: usize) -> anyhow::Result<Vec<String>> {
        use std::collections::HashSet;

        let seed = hash(object_id) as usize;
        let mut selected = Vec::with_capacity(n);
        let mut used_indices = HashSet::new();
        let mut cursor = seed % self.nodes.len();

        // First pass: pick unique nodes
        while selected.len() < n && used_indices.len() < self.nodes.len() {
            if !used_indices.contains(&cursor) {
                selected.push(self.nodes[cursor].clone());
                used_indices.insert(cursor);
            }
            cursor = (cursor + 1) % self.nodes.len();
        }

        // Second pass: if we still need more, wrap around (duplicates allowed)
        while selected.len() < n {
            selected.push(self.nodes[cursor].clone());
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
