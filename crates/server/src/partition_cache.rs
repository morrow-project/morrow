//! Bounded LRU cache for lazily activated partition resources.
//!
//! Recency is kept as a stamp per entry, with a `BTreeMap` from stamp to key.
//! Touching, inserting, removing and evicting each cost O(log n). They do not
//! scan the whole cache, which matters because appends update it under a lock.

use std::collections::{BTreeMap, HashMap};
use std::hash::Hash;

#[derive(Debug)]
pub struct PartitionResourceCache<K, V> {
    capacity: usize,
    values: HashMap<K, (V, u64)>,
    recency: BTreeMap<u64, K>,
    next_stamp: u64,
    evictions: u64,
}

impl<K: Clone + Eq + Hash, V> PartitionResourceCache<K, V> {
    pub fn new(capacity: usize) -> Option<Self> {
        (capacity > 0).then_some(Self {
            capacity,
            values: HashMap::new(),
            recency: BTreeMap::new(),
            next_stamp: 0,
            evictions: 0,
        })
    }

    pub fn get(&mut self, key: &K) -> Option<&V> {
        self.touch(key);
        self.values.get(key).map(|(value, _)| value)
    }

    pub fn insert(&mut self, key: K, value: V) -> Option<V> {
        let stamp = self.next_stamp();
        let previous = self.values.insert(key.clone(), (value, stamp));
        if let Some((_, previous_stamp)) = &previous {
            self.recency.remove(previous_stamp);
        }
        self.recency.insert(stamp, key.clone());
        while self.values.len() > self.capacity {
            let Some((&oldest_stamp, oldest)) = self.recency.first_key_value() else {
                break;
            };
            if oldest == &key {
                break;
            }
            let oldest = oldest.clone();
            self.recency.remove(&oldest_stamp);
            self.values.remove(&oldest);
            self.evictions = self.evictions.saturating_add(1);
        }
        previous.map(|(value, _)| value)
    }

    pub fn remove(&mut self, key: &K) -> Option<V> {
        let (value, stamp) = self.values.remove(key)?;
        self.recency.remove(&stamp);
        Some(value)
    }

    pub fn len(&self) -> usize {
        self.values.len()
    }

    pub fn evictions(&self) -> u64 {
        self.evictions
    }

    pub fn clear(&mut self) {
        self.values.clear();
        self.recency.clear();
    }

    fn next_stamp(&mut self) -> u64 {
        let stamp = self.next_stamp;
        self.next_stamp = self.next_stamp.wrapping_add(1);
        stamp
    }

    fn touch(&mut self, key: &K) {
        let Some((_, old_stamp)) = self.values.get(key) else {
            return;
        };
        let old_stamp = *old_stamp;
        let stamp = self.next_stamp();
        self.recency.remove(&old_stamp);
        self.recency.insert(stamp, key.clone());
        if let Some((_, current)) = self.values.get_mut(key) {
            *current = stamp;
        }
    }
}
