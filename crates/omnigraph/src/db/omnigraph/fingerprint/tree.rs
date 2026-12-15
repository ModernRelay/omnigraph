//! The v1 tree is independent of batch and file boundaries. Only the
//! compact leaves survive the scan. A fork shares every unmodified bucket.
use super::*;

// The pinned Rust 1.97 BTreeMap (alloc/collections/btree/{node,map}.rs)
// has 11 slots, a header of at most 16 bytes and up to 12 child pointers.
// Every non-root node holds at least five entries, even after deletions.
const ROW_NODE_BYTES: u64 = 16 + 11 * size_of::<(Box<str>, Digest)>() as u64 + 12 * 8;
const NODE_SHARE: u64 = ROW_NODE_BYTES.div_ceil(5);
// Allow 32 bytes per boxed ID allocation in addition to its actual length.
const ROW_BYTES: u64 = NODE_SHARE + 32;
// A bucket's first row already pays one share of its root. Cover the rest
// once, plus the Arc<Bucket>, outer map and changed set entries.
const BUCKET_BYTES: u64 = ROW_NODE_BYTES - NODE_SHARE + 256;
pub(super) const MAX_TREE_BYTES: u64 = 512 << 20;

#[derive(Clone, Default)]
struct Bucket {
    rows: BTreeMap<Box<str>, Digest>,
    digest: Digest,
}

#[derive(Clone, Default)]
pub(super) struct Tree {
    buckets: BTreeMap<u16, Arc<Bucket>>,
    count: u64,
    pub(super) bytes: u64,
    digest: Digest,
}

fn route(id: &str) -> u16 {
    let hash = Sha256::digest(id.as_bytes());
    u16::from_be_bytes([hash[0], hash[1]])
}

impl Tree {
    pub(super) fn check(&self, entry: &DatasetEntry) -> Result<Digest> {
        check_count(entry, self.count)?;
        Ok(self.digest)
    }

    fn hash(&self, ty: &Type<'_>) -> Digest {
        let mut hash = Hash::new(b"type");
        hash.identity(ty);
        hash.number(self.count);
        hash.number(self.buckets.len() as u64);
        for (number, bucket) in &self.buckets {
            hash.0.update(number.to_be_bytes());
            hash.0.update(bucket.digest);
        }
        hash.finish()
    }
}

#[derive(Default)]
pub(super) struct Builder {
    tree: Tree,
    changed: BTreeSet<u16>,
}

impl Builder {
    pub(super) fn from_base(tree: &Tree) -> Self {
        Self {
            tree: tree.clone(),
            ..Self::default()
        }
    }

    pub(super) fn apply(
        &mut self,
        id: &str,
        digest: Digest,
        remove: bool,
        prior: u64,
    ) -> Result<()> {
        let number = route(id);
        let bytes = ROW_BYTES + id.len() as u64;
        let tree = &mut self.tree;
        if remove {
            let bucket = tree
                .buckets
                .get_mut(&number)
                .ok_or_else(|| OmniError::manifest("missing fingerprint before-image"))?;
            if Arc::make_mut(bucket).rows.remove(id) != Some(digest) {
                return Err(OmniError::manifest(
                    "fingerprint before-image disagrees with its immutable base",
                ));
            }
            tree.count -= 1;
            tree.bytes -= bytes;
            if bucket.rows.is_empty() {
                tree.buckets.remove(&number);
                tree.bytes -= BUCKET_BYTES;
            }
        } else {
            let bucket = tree.buckets.entry(number).or_insert_with(|| {
                tree.bytes += BUCKET_BYTES;
                Arc::default()
            });
            tree.bytes += bytes;
            limit("fingerprint_tree_bytes", MAX_TREE_BYTES, prior + tree.bytes)?;
            if Arc::make_mut(bucket)
                .rows
                .insert(id.into(), digest)
                .is_some()
            {
                return Err(OmniError::manifest(
                    "duplicate logical ID in fingerprint input",
                ));
            }
            tree.count += 1;
        }
        self.changed.insert(number);
        Ok(())
    }

    pub(super) fn finish(mut self, ty: &Type<'_>) -> Arc<Tree> {
        for number in self.changed {
            let Some(bucket) = self.tree.buckets.get_mut(&number) else {
                continue;
            };
            let mut hash = Hash::new(b"bucket");
            hash.0.update(number.to_be_bytes());
            hash.number(bucket.rows.len() as u64);
            for (id, digest) in &bucket.rows {
                hash.bytes(id.as_bytes());
                hash.0.update(digest);
            }
            Arc::make_mut(bucket).digest = hash.finish();
        }
        self.tree.digest = self.tree.hash(ty);
        Arc::new(self.tree)
    }
}

pub(super) fn check_count(entry: &DatasetEntry, count: u64) -> Result<()> {
    if count != entry.entity_count {
        return Err(OmniError::manifest(format!(
            "fingerprint scanned {count} live rows in {}, expected {}",
            entry.type_key, entry.entity_count
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn million_nodes_and_million_edges_with_uuid_ids_fit_one_tree_budget() {
        // A collision isolates the additional row charge from the cost of
        // opening a bucket. Extrapolate with every bucket occupied.
        let a = "00000000-0000-4000-8000-00000000005d";
        let b = "00000000-0000-4000-8000-00000000012e";
        assert_eq!(route(a), route(b));
        let mut builder = Builder::default();
        builder.apply(a, [1; 32], false, 0).unwrap();
        let first = builder.tree.bytes;
        builder.apply(b, [2; 32], false, 0).unwrap();
        let additional = builder.tree.bytes - first;
        let buckets = u64::from(u16::MAX) + 1;
        let per_type = buckets * first + (1_000_000 - buckets) * additional;
        assert!(2 * per_type < MAX_TREE_BYTES, "{} bytes", 2 * per_type);

        builder.apply(a, [1; 32], true, 0).unwrap();
        assert_eq!(builder.tree.bytes, first);
        builder.apply(b, [2; 32], true, 0).unwrap();
        assert_eq!(builder.tree.bytes, 0);
    }
}
