use super::{
    BatchData, ObjectBatch, ObjectRef,
    format::{Pack, hash_matches},
    index::{Address, Node, Root},
};
use anyhow::{Context as _, Result, ensure};
use object_store::{ObjectStore, path::Path};
use sha2::{Digest as _, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

impl ObjectRef {
    /// Authenticate the complete index tree and discover immutable storage dependencies.
    /// A failed read forbids physical sweep.
    ///
    /// # Errors
    /// Rejects missing/corrupt roots, incompatible indexes or invalid child addresses.
    pub async fn dependencies(&self, store: &Arc<dyn ObjectStore>) -> Result<Vec<String>> {
        let root: Root<serde_json::Value> = self.read_root(store).await?;
        ensure!(root.schema == self.schema(), "invalid reachability root schema");
        if let Some(inline) = root.inline {
            ensure!(root.pack.is_none(), "inline index retains external pack");
            inline.validate_inline(&root.node.context("inline index lacks summary")?)?;
            return inline.inline_paths().context("inline index is not a leaf");
        }
        let (pack, node) = match (root.pack, root.node) {
            (None, None) => return Ok(Vec::new()),
            (Some(pack), Some(node)) => (pack, node),
            _ => anyhow::bail!("incomplete reachability root"),
        };
        pack.validate()?;
        ensure!(
            pack.path == format!("pgderive/pack/{}", pack.digest()),
            "qualified index pack path"
        );
        ensure!(
            node.offset.checked_add(node.length) == Some(pack.bytes),
            "invalid reachability root range"
        );
        let path = self.child_path(&pack.path);
        let packed = super::bounded::get(store, &Path::from(path.clone()), pack.bytes).await?;
        ensure!(hash_matches(&packed, pack.digest()), "reachability index pack checksum mismatch");
        walk(path, &pack, node, |address| {
            let start = usize::try_from(address.offset)?;
            let end = start
                .checked_add(usize::try_from(address.length)?)
                .context("reachability node range overflow")?;
            Ok(Some(packed.get(start..end).context("reachability node exceeds packed index")?))
        })
        .await?
        .context("missing reachability frame")
    }
}

// Both cold and resident marks must traverse every physical leaf, even for a slice.
async fn walk<T: serde::de::DeserializeOwned, B: std::ops::Deref>(
    path: String,
    pack: &Pack,
    node: Address<T>,
    mut frame: impl FnMut(&Address<T>) -> Result<Option<B>>,
) -> Result<Option<Vec<String>>>
where
    B::Target: AsRef<[u8]>,
{
    let mut dependencies = BTreeSet::from([path]);
    let mut pending = vec![node];
    let mut examined = 0_u64;
    while let Some(address) = pending.pop() {
        examined = examined.checked_add(address.length).context("index traversal byte overflow")?;
        ensure!(examined <= pack.bytes, "index traversal exceeds physical metadata");
        address.validate(pack.bytes)?;
        let Some(data) = frame(&address)? else { return Ok(None) };
        let bytes = (*data).as_ref();
        super::work::spend(bytes.len()).await;
        ensure!(hash_matches(bytes, &address.hash), "reachability index page checksum mismatch");
        let decoded = super::compression::decode(bytes)?;
        super::work::spend(decoded.len()).await;
        let node: Node<T> = serde_json::from_slice(&decoded)?;
        node.validate_structure(&address, pack.bytes)?;
        match node {
            Node::Branch(children) => pending.extend(children),
            Node::Leaf(leaves) => {
                dependencies.extend(leaves.into_iter().map(|leaf| leaf.pack.path));
            }
        }
    }
    ensure!(examined == pack.bytes, "index contains unreachable metadata bytes");
    Ok(Some(dependencies.into_iter().collect()))
}

impl<T> Node<T> {
    fn inline_paths(&self) -> Option<Vec<String>> {
        let Self::Leaf(leaves) = self else { return None };
        Some(
            leaves
                .iter()
                .map(|leaf| &leaf.pack.path)
                .collect::<BTreeSet<_>>()
                .into_iter()
                .cloned()
                .collect(),
        )
    }
}

impl<K: BatchData, V: BatchData> ObjectBatch<K, V> {
    pub(crate) async fn resident_dependencies(
        &self,
        store: &Arc<dyn ObjectStore>,
    ) -> Result<Option<Vec<String>>> {
        if !Arc::ptr_eq(store, &self.store) {
            return Ok(None);
        }
        let Some(pack) = &self.index.pack else {
            return Ok(self.head.as_ref().and_then(|head| head.node().inline_paths()));
        };
        let node = self.index.node.clone().context("missing index root")?;
        let mut frames = BTreeMap::new();
        let paths = walk(self.reference.child_path(&pack.path), pack, node, |address| {
            let Some(data) = self.cache.index.frame(address) else { return Ok(None) };
            ensure!(frames.insert(address.offset, data.clone()).is_none(), "duplicate index frame");
            Ok(Some(data))
        })
        .await?;
        if paths.is_none() {
            return Ok(None);
        }
        // Validate contiguous physical order without allocating a second packed buffer.
        let mut digest = Sha256::new();
        let mut offset = 0;
        for (start, data) in frames {
            ensure!(start == offset, "noncontiguous index frames");
            super::work::spend(data.len()).await;
            digest.update(data.as_slice());
            offset += u64::try_from(data.len())?;
        }
        ensure!(
            offset == pack.bytes && format!("{:x}", digest.finalize()) == pack.digest(),
            "resident index pack checksum mismatch"
        );
        Ok(paths)
    }
}
