use std::collections::HashSet;

pub struct ClusterTopology {
    nodes: Vec<String>,
}

impl ClusterTopology {
    pub fn new(nodes: Vec<String>) -> Self {
        Self { nodes }
    }

    pub fn select_nodes(&self, object_id: &str, n: usize) -> anyhow::Result<Vec<String>> {
        if n > self.nodes.len() {
            anyhow::bail!("所需节点数 {} 超过总节点数 {}", n, self.nodes.len());
        }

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
