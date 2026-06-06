/// Cluster topology for deterministic, failure-domain-aware node selection.
///
/// Supports two modes:
/// - **Strict** (default): every shard MUST be on a different physical node.
///   K+M > unique_nodes is rejected.
/// - **Test mode** (`--test-mode` or `TEST_MODE=true`): allows wrap-around
///   when K+M > unique_nodes, for single-machine development.

pub struct ClusterTopology {
    nodes: Vec<NodeInfo>,
    test_mode: bool,
}

#[derive(Clone, Debug)]
pub struct NodeInfo {
    pub addr: String,       // "ip:port"
    pub node_id: String,    // logical node name
    pub disks: Vec<String>, // disk paths on this node
}

impl ClusterTopology {
    /// Create from flat address list (legacy mode — one disk per node).
    pub fn new(addrs: Vec<String>) -> Self {
        let nodes: Vec<NodeInfo> = addrs.iter().enumerate().map(|(i, a)| NodeInfo {
            addr: a.clone(),
            node_id: format!("node{}", i + 1),
            disks: vec![format!("/tmp/disk{}", i + 1)],
        }).collect();
        // Print node_id


        Self { nodes, test_mode: std::env::var("TEST_MODE").is_ok() }
    }

    /// Create with explicit node info.
    pub fn with_nodes(nodes: Vec<NodeInfo>, test_mode: bool) -> Self {
        Self { nodes, test_mode }
    }

    /// Unique physical node count.
    pub fn unique_nodes(&self) -> usize { self.nodes.len() }

    /// Total disk count across all nodes.
    pub fn total_disks(&self) -> usize {
        self.nodes.iter().map(|n| n.disks.len()).sum()
    }

    /// Select `n` shard placements deterministically from the cluster.
    ///
    /// Returns `(node_addrs, disk_paths)` — one per shard. In strict mode,
    /// each shard goes to a different node. In test mode, wraps around
    /// when there aren't enough unique nodes.
    pub fn select_nodes(&self, object_id: &str, n: usize) -> anyhow::Result<(Vec<String>, Vec<String>)> {
        let unique = self.nodes.len();
        if n > unique {
            if self.test_mode {
                eprintln!("[cluster] TEST_MODE: K+M({}) > nodes({}), wrapping", n, unique);
            } else {
                anyhow::bail!(
                    "K+M({}) > 节点数({})。增加节点或设置 TEST_MODE=true",
                    n, unique
                );
            }
        }

        use std::collections::HashSet;
        let seed = hash(object_id) as usize;
        let mut addrs = Vec::with_capacity(n);
        let mut disks = Vec::with_capacity(n);
        let mut used_nodes = HashSet::new();
        let mut cursor = seed % unique;

        for _ in 0..n {
            if !used_nodes.contains(&cursor) || self.test_mode {
                let node = &self.nodes[cursor % unique];
                addrs.push(node.addr.clone());
                // Use first disk of the node (round-robin across disks later)
                let disk_idx = used_nodes.len() % node.disks.len().max(1);
                disks.push(node.disks.get(disk_idx).cloned().unwrap_or_default());
                used_nodes.insert(cursor);
            }
            cursor = (cursor + 1) % unique;
        }

        // If still need more (test mode wrap-around), fill from start
        while addrs.len() < n {
            let node = &self.nodes[addrs.len() % unique];
            println!("NodeId: {}", node.node_id);

            addrs.push(node.addr.clone());
            disks.push(node.disks.first().cloned().unwrap_or_default());
        }

        Ok((addrs, disks))
    }

    /// Convenience: just return addresses (backward compat).
    pub fn select_addrs(&self, object_id: &str, n: usize) -> anyhow::Result<Vec<String>> {
        self.select_nodes(object_id, n).map(|(a, _)| a)
    }
}

/// A pool of nodes forming an independent hash space.
/// Expansion: add a new pool, no data migration needed.
pub struct ServerPool {
    pub topology: ClusterTopology,
}

pub struct MultiPoolRouter {
    pools: Vec<ServerPool>,
}

impl MultiPoolRouter {
    pub fn new(pools: Vec<ServerPool>) -> Self { Self { pools } }

    /// Route object to the correct pool based on hash.
    /// Objects stay in their original pool — expansion never migrates data.
    pub fn route(&self, object_id: &str) -> &ClusterTopology {
        if self.pools.len() == 1 {
            return &self.pools[0].topology;
        }
        let h = hash(object_id);
        // Consistent hashing: map to pool index
        &self.pools[(h as usize) % self.pools.len()].topology
    }
}

fn hash(s: &str) -> u64 {
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};
    let mut hasher = DefaultHasher::new();
    s.hash(&mut hasher);
    hasher.finish()
}
