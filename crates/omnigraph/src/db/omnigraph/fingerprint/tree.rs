//! The v1 tree is independent of batch and file boundaries. Only the
//! compact leaves survive the scan. A fork shares every unmodified bucket.
use super::*;

const ROW_BYTES: u64 = 192;
const BUCKET_BYTES: u64 = 768;
// Includes conservative B-tree node and Arc overhead. No keys spill to disk.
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
