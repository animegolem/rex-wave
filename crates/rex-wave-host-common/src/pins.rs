//! Bounded, FIFO-evicting persistent pin store (`cap = 1024`) with snapshot-outside-lock
//! atomic serialization so callers never perform synchronous disk IO under a `std::sync::Mutex`.

use serde::Serialize;
use serde::de::DeserializeOwned;
use std::collections::{BTreeMap, VecDeque};
use std::io;
use std::path::Path;

pub const DEFAULT_PIN_CAP: usize = 1024;
const MAX_PIN_FILE_BYTES: u64 = 2 * 1024 * 1024;

#[derive(Clone, Debug)]
pub struct BoundedPinStore<K, V> {
    order: VecDeque<K>,
    entries: BTreeMap<K, V>,
    cap: usize,
}

impl<K: Ord, V> Default for BoundedPinStore<K, V> {
    fn default() -> Self {
        Self::with_cap(DEFAULT_PIN_CAP)
    }
}

impl<K: Ord, V> BoundedPinStore<K, V> {
    pub fn with_cap(cap: usize) -> Self {
        Self {
            order: VecDeque::new(),
            entries: BTreeMap::new(),
            cap: cap.max(1),
        }
    }

    pub fn get(&self, key: &K) -> Option<&V> {
        self.entries.get(key)
    }

    /// Inserts `key -> val` if absent, returning the evicted `(K, V)` if capacity was reached.
    /// If `key` already exists, leaves the existing entry unchanged and returns `None`.
    pub fn insert_if_absent(&mut self, key: K, val: V) -> Option<(K, V)>
    where
        K: Clone,
    {
        if self.entries.contains_key(&key) {
            return None;
        }
        let mut evicted = None;
        if self.entries.len() >= self.cap
            && let Some(oldest) = self.order.pop_front()
            && let Some(old_val) = self.entries.remove(&oldest)
        {
            evicted = Some((oldest, old_val));
        }
        self.order.push_back(key.clone());
        self.entries.insert(key, val);
        evicted
    }

    /// Rolls back a failed `insert_if_absent` (restoring `evicted` to the front).
    pub fn rollback_insert(&mut self, key: &K, evicted: Option<(K, V)>)
    where
        K: Clone + PartialEq,
    {
        self.entries.remove(key);
        if self.order.back() == Some(key) {
            self.order.pop_back();
        } else {
            self.order.retain(|k| k != key);
        }
        if let Some((old_k, old_v)) = evicted {
            self.order.push_front(old_k.clone());
            self.entries.insert(old_k, old_v);
        }
    }

    pub fn load_rows<R, F>(path: &Path, split: F) -> Self
    where
        K: Clone,
        R: DeserializeOwned,
        F: Fn(R) -> (K, V),
    {
        let Ok(bytes) = rex_wave_fs::read_regular_bounded(path, MAX_PIN_FILE_BYTES) else {
            return Self::default();
        };
        let Ok(rows) = serde_json::from_slice::<Vec<R>>(&bytes) else {
            return Self::default();
        };
        let mut store = Self::default();
        for row in rows {
            let (k, v) = split(row);
            if !store.entries.contains_key(&k) {
                store.order.push_back(k.clone());
            }
            store.entries.insert(k, v);
        }
        store
    }

    pub fn encode_rows<R, F>(&self, build: F) -> io::Result<Vec<u8>>
    where
        R: Serialize,
        F: Fn(&K, &V) -> R,
    {
        let rows: Vec<R> = self
            .order
            .iter()
            .filter_map(|k| self.entries.get(k).map(|v| build(k, v)))
            .collect();
        serde_json::to_vec(&rows).map_err(io::Error::other)
    }

    pub fn write_bytes_atomic(path: &Path, bytes: &[u8]) -> io::Result<()> {
        rex_wave_fs::write_atomic_path(path, bytes, 0o600, false)
    }
}
