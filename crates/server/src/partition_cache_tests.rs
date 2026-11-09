use super::partition_cache::*;

#[test]
fn cache_evicts_idle_resources_at_a_hard_bound() {
    let mut cache = PartitionResourceCache::new(2).unwrap();
    cache.insert("a", 1);
    cache.insert("b", 2);
    assert_eq!(cache.get(&"a"), Some(&1));
    cache.insert("c", 3);
    assert_eq!(cache.len(), 2);
    assert!(cache.get(&"b").is_none());
    assert_eq!(cache.evictions(), 1);
}

#[test]
fn cache_evicts_least_recently_used_and_reinserts_refresh_recency() {
    let mut cache = PartitionResourceCache::new(3).unwrap();
    cache.insert("a", 1);
    cache.insert("b", 2);
    cache.insert("c", 3);
    assert_eq!(cache.get(&"a"), Some(&1));
    cache.insert("b", 20);
    cache.insert("d", 4);
    assert!(cache.get(&"c").is_none(), "c is the least recently used");
    assert_eq!(cache.get(&"a"), Some(&1));
    assert_eq!(cache.get(&"b"), Some(&20));
    assert_eq!(cache.get(&"d"), Some(&4));
    assert_eq!(cache.evictions(), 1);
}

#[test]
fn cache_remove_and_clear_keep_recency_consistent() {
    let mut cache = PartitionResourceCache::new(2).unwrap();
    cache.insert("a", 1);
    cache.insert("b", 2);
    assert_eq!(cache.remove(&"a"), Some(1));
    assert_eq!(cache.remove(&"a"), None);
    cache.insert("c", 3);
    assert_eq!(cache.len(), 2);
    assert_eq!(
        cache.evictions(),
        0,
        "removing a key frees a slot without eviction"
    );
    cache.clear();
    assert_eq!(cache.len(), 0);
    cache.insert("d", 4);
    cache.insert("e", 5);
    cache.insert("f", 6);
    assert_eq!(cache.len(), 2);
    assert_eq!(cache.evictions(), 1);
}
