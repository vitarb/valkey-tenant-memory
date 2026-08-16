use std::collections::BTreeMap;

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Counters {
    pub bytes: u64,
    pub keys: u64,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Usage {
    pub total: Counters,
    pub db0: Counters,
    pub databases: BTreeMap<i32, Counters>,
}

impl Usage {
    pub fn get(&self, db: Option<i32>) -> Counters {
        db.map_or(self.total, |id| {
            if id == 0 {
                self.db0
            } else {
                self.databases.get(&id).copied().unwrap_or_default()
            }
        })
    }

    pub fn apply(
        &mut self,
        db: i32,
        old_bytes: u64,
        new_bytes: u64,
        old_exists: bool,
        new_exists: bool,
    ) -> bool {
        let mut valid = true;
        valid &= apply_counter(&mut self.total.bytes, old_bytes, new_bytes);
        valid &= apply_counter(
            &mut self.total.keys,
            u64::from(old_exists),
            u64::from(new_exists),
        );
        let database = if db == 0 {
            &mut self.db0
        } else {
            self.databases.entry(db).or_default()
        };
        valid &= apply_counter(&mut database.bytes, old_bytes, new_bytes);
        valid &= apply_counter(
            &mut database.keys,
            u64::from(old_exists),
            u64::from(new_exists),
        );
        if db != 0 && database == &Counters::default() {
            self.databases.remove(&db);
        }
        valid
    }

    pub fn clear_db(&mut self, db: Option<i32>) -> bool {
        let Some(db) = db else {
            *self = Self::default();
            return true;
        };
        let removed = if db == 0 {
            std::mem::take(&mut self.db0)
        } else {
            let Some(removed) = self.databases.remove(&db) else {
                return true;
            };
            removed
        };
        let bytes_valid = self.total.bytes >= removed.bytes;
        let keys_valid = self.total.keys >= removed.keys;
        self.total.bytes = self.total.bytes.saturating_sub(removed.bytes);
        self.total.keys = self.total.keys.saturating_sub(removed.keys);
        bytes_valid && keys_valid
    }

    pub fn swap_db(&mut self, first: i32, second: i32) {
        let first_usage = self.take_db(first);
        let second_usage = self.take_db(second);
        self.put_db(first, second_usage);
        self.put_db(second, first_usage);
    }

    fn take_db(&mut self, db: i32) -> Counters {
        if db == 0 {
            std::mem::take(&mut self.db0)
        } else {
            self.databases.remove(&db).unwrap_or_default()
        }
    }

    fn put_db(&mut self, db: i32, value: Counters) {
        if db == 0 {
            self.db0 = value;
        } else if value != Counters::default() {
            self.databases.insert(db, value);
        }
    }
}

fn apply_counter(counter: &mut u64, old: u64, new: u64) -> bool {
    if new >= old {
        let increase = new - old;
        let (updated, overflow) = counter.overflowing_add(increase);
        *counter = if overflow { u64::MAX } else { updated };
        !overflow
    } else {
        let decrease = old - new;
        let valid = *counter >= decrease;
        *counter = counter.saturating_sub(decrease);
        valid
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Tenant {
    pub prefix: Vec<u8>,
    pub live: Usage,
    pub staging: Usage,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Registry {
    pub tenants: Vec<Tenant>,
    trie: Vec<TrieNode>,
    pub hash: u64,
    pub canonical_config: String,
}

impl Default for Registry {
    fn default() -> Self {
        Self::parse("", None).expect("empty registry is valid")
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
struct TrieNode {
    tenant: Option<usize>,
    children: Vec<(u8, usize)>,
}

impl Registry {
    pub fn parse(config: &str, previous: Option<&Self>) -> Result<Self, &'static str> {
        let mut tenants = Vec::new();
        if !config.is_empty() {
            for encoded in config.split(',') {
                if encoded.is_empty() {
                    return Err("prefixes must be non-empty canonical unpadded base64url values");
                }
                let prefix = URL_SAFE_NO_PAD.decode(encoded).map_err(|_| {
                    "prefixes must be non-empty canonical unpadded base64url values"
                })?;
                if prefix.is_empty() || URL_SAFE_NO_PAD.encode(&prefix) != encoded {
                    return Err("prefixes must be non-empty canonical unpadded base64url values");
                }
                tenants.push(Tenant {
                    prefix,
                    ..Tenant::default()
                });
            }
        }
        tenants.sort_unstable_by(|left, right| left.prefix.cmp(&right.prefix));
        for pair in tenants.windows(2) {
            if pair[1].prefix.starts_with(&pair[0].prefix) {
                return Err("tenant prefixes must be unique and prefix-free");
            }
        }

        if let Some(previous) = previous {
            for tenant in &mut tenants {
                if let Ok(index) = previous
                    .tenants
                    .binary_search_by(|old| old.prefix.cmp(&tenant.prefix))
                {
                    tenant.live = previous.tenants[index].live.clone();
                    tenant.staging = previous.tenants[index].staging.clone();
                }
            }
            for old in &previous.tenants {
                if tenants
                    .binary_search_by(|tenant| tenant.prefix.cmp(&old.prefix))
                    .is_err()
                    && (old.live.total.keys != 0 || old.staging.total.keys != 0)
                {
                    return Err(
                        "a tenant prefix can be removed only after its tracked key count reaches zero",
                    );
                }
            }
        }

        let canonical_config = tenants
            .iter()
            .map(|tenant| URL_SAFE_NO_PAD.encode(&tenant.prefix))
            .collect::<Vec<_>>()
            .join(",");
        let hash = registry_hash(&tenants);
        let trie = build_trie(&tenants);
        Ok(Self {
            tenants,
            trie,
            hash,
            canonical_config,
        })
    }

    pub fn matching_index(&self, key: &[u8]) -> Option<usize> {
        let mut node_index = 0;
        for byte in key {
            let node = &self.trie[node_index];
            let child = node
                .children
                .binary_search_by_key(byte, |(child_byte, _)| *child_byte)
                .ok()?;
            node_index = node.children[child].1;
            if let Some(tenant) = self.trie[node_index].tenant {
                return Some(tenant);
            }
        }
        self.trie[node_index].tenant
    }

    pub fn exact_index(&self, prefix: &[u8]) -> Option<usize> {
        self.tenants
            .binary_search_by(|tenant| tenant.prefix.as_slice().cmp(prefix))
            .ok()
    }
}

fn build_trie(tenants: &[Tenant]) -> Vec<TrieNode> {
    let mut trie = vec![TrieNode::default()];
    for (tenant_index, tenant) in tenants.iter().enumerate() {
        let mut node_index = 0;
        for byte in &tenant.prefix {
            let child = trie[node_index]
                .children
                .binary_search_by_key(byte, |(child_byte, _)| *child_byte);
            node_index = match child {
                Ok(position) => trie[node_index].children[position].1,
                Err(position) => {
                    let child_index = trie.len();
                    trie.push(TrieNode::default());
                    trie[node_index]
                        .children
                        .insert(position, (*byte, child_index));
                    child_index
                }
            };
        }
        trie[node_index].tenant = Some(tenant_index);
    }
    trie
}

fn registry_hash(tenants: &[Tenant]) -> u64 {
    const OFFSET: u64 = 1_469_598_103_934_665_603;
    const PRIME: u64 = 1_099_511_628_211;
    let mut hash = OFFSET;
    for tenant in tenants {
        for byte in (tenant.prefix.len() as u64).to_le_bytes() {
            hash = (hash ^ u64::from(byte)).wrapping_mul(PRIME);
        }
        for byte in &tenant.prefix {
            hash = (hash ^ u64::from(*byte)).wrapping_mul(PRIME);
        }
    }
    hash
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn config(prefixes: &[&[u8]]) -> String {
        prefixes
            .iter()
            .map(|prefix| URL_SAFE_NO_PAD.encode(prefix))
            .collect::<Vec<_>>()
            .join(",")
    }

    #[test]
    fn matches_sorted_prefixes_without_allocating_per_key() {
        let registry =
            Registry::parse(&config(&[b"tenant-c:", b"tenant-a:", b"tenant-b:"]), None).unwrap();
        assert_eq!(registry.tenants[0].prefix, b"tenant-a:");
        assert_eq!(registry.matching_index(b"tenant-b:key"), Some(1));
        assert_eq!(registry.matching_index(b"tenant-z:key"), None);
    }

    #[test]
    fn rejects_overlap_and_noncanonical_encoding() {
        assert!(Registry::parse(&config(&[b"a", b"ab"]), None).is_err());
        assert!(Registry::parse("YQ==", None).is_err());
        assert!(Registry::parse("", None).is_ok());
    }

    #[test]
    fn preserves_existing_usage_on_reconfiguration() {
        let mut old = Registry::parse(&config(&[b"a:", b"b:"]), None).unwrap();
        old.tenants[1].live.apply(0, 0, 128, false, true);
        let updated = Registry::parse(&config(&[b"c:", b"b:"]), Some(&old)).unwrap();
        assert_eq!(updated.tenants[0].prefix, b"b:");
        assert_eq!(updated.tenants[0].live.total.bytes, 128);
    }

    #[test]
    fn prevents_removing_a_live_tenant() {
        let mut old = Registry::parse(&config(&[b"a:"]), None).unwrap();
        old.tenants[0].live.apply(0, 0, 128, false, true);
        assert!(Registry::parse("", Some(&old)).is_err());
    }

    #[test]
    fn db_zero_fast_path_and_sparse_databases_swap_cleanly() {
        let mut usage = Usage::default();
        assert!(usage.apply(0, 0, 10, false, true));
        assert!(usage.apply(3, 0, 20, false, true));
        usage.swap_db(0, 3);
        assert_eq!(usage.get(Some(0)), Counters { bytes: 20, keys: 1 });
        assert_eq!(usage.get(Some(3)), Counters { bytes: 10, keys: 1 });
        assert!(usage.clear_db(Some(0)));
        assert_eq!(usage.total, Counters { bytes: 10, keys: 1 });
    }

    proptest! {
        #[test]
        fn usage_tracks_arbitrary_valid_deltas(values in prop::collection::vec(0_u64..1_000_000, 1..200)) {
            let mut usage = Usage::default();
            let mut current = 0;
            for value in values {
                prop_assert!(usage.apply(0, current, value, current != 0, value != 0));
                current = value;
                prop_assert_eq!(usage.total.bytes, current);
                prop_assert_eq!(usage.total.keys, u64::from(current != 0));
            }
        }
    }
}
