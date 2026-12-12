use std::collections::BTreeSet;

pub(crate) fn initial_partition_leader(replica_order: &[u64], partition: u32) -> u64 {
    replica_order[partition as usize % replica_order.len()]
}

/// Select a stable, bounded replica set for a partition. Rendezvous ordering
/// avoids shifting every existing partition when a broker is added, while the
/// deterministic node-id tie-break keeps bootstrap and restart decisions equal.
pub(crate) fn initial_partition_replicas(
    stream: &str,
    partition: u32,
    data_nodes: &[u64],
    replica_count: usize,
) -> Vec<u64> {
    let count = replica_count.min(data_nodes.len()).max(1);
    let mut scored = data_nodes
        .iter()
        .copied()
        .map(|node_id| (rendezvous_score(stream, partition, node_id), node_id))
        .collect::<Vec<_>>();
    scored.sort_by(|(left_score, left_node), (right_score, right_node)| {
        right_score
            .cmp(left_score)
            .then_with(|| left_node.cmp(right_node))
    });
    scored
        .into_iter()
        .take(count)
        .map(|(_, node)| node)
        .collect()
}

fn rendezvous_score(stream: &str, partition: u32, node_id: u64) -> u64 {
    let mut hash = 0xcbf29ce484222325_u64;
    for byte in stream
        .as_bytes()
        .iter()
        .copied()
        .chain(partition.to_be_bytes())
        .chain(node_id.to_be_bytes())
    {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash
}

pub(crate) fn data_node_ids_for_role(
    role: crate::config::ClusterRole,
    controller_voters: &[u64],
    node_ids: impl IntoIterator<Item = u64>,
) -> BTreeSet<u64> {
    node_ids
        .into_iter()
        .filter(|node_id| {
            matches!(role, crate::config::ClusterRole::Combined)
                || !controller_voters.contains(node_id)
        })
        .collect()
}
