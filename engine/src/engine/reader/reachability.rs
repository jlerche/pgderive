use super::{
    BatchData, ObjectBatch, ObjectRef,
    format::hash_matches,
    index::{Node, Root},
};
use anyhow::{Context as _, Result, ensure};
use object_store::{ObjectStore, path::Path};
use std::{collections::BTreeSet, sync::Arc};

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
        let mut dependencies = BTreeSet::from([path]);
        let mut pending = vec![node];
        let mut examined = 0_u64;
        while let Some(address) = pending.pop() {
            examined =
                examined.checked_add(address.length).context("index traversal byte overflow")?;
            ensure!(examined <= pack.bytes, "index traversal exceeds physical metadata");
            address.validate(pack.bytes)?;
            let start = usize::try_from(address.offset)?;
            let end = start
                .checked_add(usize::try_from(address.length)?)
                .context("reachability node range overflow")?;
            let bytes = packed.get(start..end).context("reachability node exceeds packed index")?;
            ensure!(
                hash_matches(bytes, &address.hash),
                "reachability index page checksum mismatch"
            );
            let node: Node<serde_json::Value> =
                serde_json::from_slice(&super::compression::decode(bytes)?)?;
            node.validate_structure(&address, pack.bytes)?;
            match node {
                Node::Branch(children) => pending.extend(children),
                Node::Leaf(leaves) => {
                    dependencies.extend(leaves.into_iter().map(|leaf| leaf.pack.path));
                }
            }
        }
        ensure!(examined == pack.bytes, "index contains unreachable metadata bytes");
        Ok(dependencies.into_iter().collect())
    }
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

// An inline head is the complete authenticated physical leaf, even when
// this reader exposes only an extent. A paged root needs the full traversal.
impl<K: BatchData, V: BatchData> ObjectBatch<K, V> {
    pub(crate) fn resident_dependencies(
        &self,
        store: &Arc<dyn ObjectStore>,
    ) -> Option<Vec<String>> {
        if !Arc::ptr_eq(store, &self.store) || self.index.pack.is_some() {
            return None;
        }
        self.head.as_ref()?.node().inline_paths()
    }
}
