use super::{
    BatchData, BatchReader, BlockCache, Cursor, Entry,
    format::{Block, Pack, hash, hash_matches, valid_hash, validate},
    index::{Address, Authenticated, Leaf, Node, Placed, Root},
};
use super::{cache::range::Mode, cursor::Indexed};
use anyhow::{Context, Result, ensure};
use object_store::{ObjectStore, path::Path};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

type SharedNode<K, V> = Arc<Node<(K, V)>>;

pub(super) enum Seek<'a, K, V> {
    Key(&'a K),
    Range(&'a K, &'a K),
    From(&'a K),
    After(&'a K),
    Weights(&'a (K, V), &'a (K, V)),
}
impl<K: Ord, V: Ord> Seek<'_, K, V> {
    fn before(&self, last: &(K, V)) -> bool {
        match *self {
            Self::Key(key) | Self::Range(key, _) | Self::From(key) => last.0 < *key,
            Self::After(key) => last.0 <= *key,
            Self::Weights(first, _) => last < first,
        }
    }
    fn past(&self, first: &(K, V)) -> bool {
        match *self {
            Self::Key(key) | Self::Range(_, key) => first.0 > *key,
            Self::From(_) | Self::After(_) => false,
            Self::Weights(_, last) => first > last,
        }
    }
}

/// Coarse immutable-object reference suitable for a trusted membership catalog.
/// Key/value fences stay in the object's index, not in `PostgreSQL`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObjectRef {
    path: String,
    bytes: u64,
    hash: String,
    schema: String,
    #[serde(deserialize_with = "Option::<String>::deserialize")]
    namespace: Option<String>,
    #[serde(deserialize_with = "Option::<std::ops::Range<usize>>::deserialize")]
    pub(super) blocks: Option<std::ops::Range<usize>>,
}

impl ObjectRef {
    /// Whether two extents retain the same immutable physical object and dependencies.
    pub(crate) fn same_storage(&self, other: &Self) -> bool {
        self.path == other.path
            && self.bytes == other.bytes
            && self.hash == other.hash
            && self.schema == other.schema
            && self.namespace == other.namespace
    }
    pub(crate) fn namespace(&self) -> Option<&str> {
        self.namespace.as_deref()
    }
    pub(super) fn qualify(&mut self, namespace: &str) -> Result<()> {
        ensure!(
            valid_namespace(namespace) && self.namespace.is_none(),
            "invalid immutable upload namespace"
        );
        self.path = format!("{namespace}/{}", self.path);
        self.namespace = Some(namespace.into());
        Ok(())
    }
    pub(crate) fn validate_identity(&self) -> Result<()> {
        ensure!(
            self.blocks.as_ref().is_none_or(|range| range.start < range.end),
            "empty run extent"
        );
        ensure!(valid_hash(&self.hash), "invalid immutable root hash");
        let path = if let Some(namespace) = &self.namespace {
            ensure!(valid_namespace(namespace), "invalid upload namespace");
            self.path.strip_prefix(namespace).and_then(|path| path.strip_prefix('/'))
        } else {
            Some(self.path.as_str())
        };
        ensure!(
            path.and_then(|path| path.strip_prefix("pgderive/batch/")) == Some(self.hash.as_str()),
            "invalid immutable root identity"
        );
        Ok(())
    }
    pub(super) fn child_path(&self, path: &str) -> String {
        self.namespace
            .as_ref()
            .map_or_else(|| path.to_owned(), |namespace| format!("{namespace}/{path}"))
    }
    /// Exact key/value codec and ordering identity.
    #[must_use]
    pub fn schema(&self) -> &str {
        &self.schema
    }
    pub(super) async fn read_root<T: serde::de::DeserializeOwned>(
        &self,
        store: &Arc<dyn ObjectStore>,
    ) -> Result<Root<T>> {
        self.validate_identity()?;
        ensure!(
            self.bytes > 0 && self.bytes <= u64::try_from(super::bounded::MAX_BYTES)?,
            "invalid index byte limit"
        );
        let path = Path::from(self.path.as_str());
        let bytes = super::bounded::get(store, &path, self.bytes).await?;
        ensure!(hash_matches(&bytes, &self.hash), "root checksum mismatch");
        Ok(serde_json::from_slice(&super::compression::decode(&bytes)?)?)
    }
    /// Content-addressed object path.
    #[must_use]
    pub fn path(&self) -> &str {
        &self.path
    }
}

type Head<K, V> = Option<Arc<Authenticated<(K, V)>>>;
type IndexData<K, V> = (Vec<Pack>, Vec<Placed<(K, V)>>);
type IndexUpload<K, V> = (ObjectRef, Root<(K, V)>, Head<K, V>);

/// Open immutable JSON+Zstd batch with paged object-local indexes and lazy blocks.
#[derive(Debug, Clone)]
pub struct ObjectBatch<K: BatchData, V: BatchData> {
    pub(super) store: Arc<dyn ObjectStore>,
    pub(super) reference: Arc<ObjectRef>,
    pub(super) index: Arc<Root<(K, V)>>,
    pub(super) head: Head<K, V>,
    // Only canonical writer output with authenticated packed index pages.
    // A lazy open or a root containing reused blocks earns no such proof.
    pub(super) canonical_pack: bool,
    pub(super) rows: usize,
    pub(super) max_weight: u64,
    pub(super) cache: Arc<BlockCache>,
    pub(super) span: Option<Arc<super::slices::Span<K, V>>>,
}

pub struct SelectedBlock<K: BatchData, V: BatchData> {
    pub(crate) ordinal: usize,
    owner: Arc<Root<(K, V)>>,
    pub(super) leaf: Leaf<(K, V)>,
}

impl<K: BatchData, V: BatchData> SelectedBlock<K, V> {
    pub(crate) fn charge(&self) -> Result<usize> {
        super::bounded::encoded_len(&self.leaf)?
            .checked_mul(2)
            .and_then(|bytes| bytes.checked_add(std::mem::size_of::<Self>()))
            .context("selected index page charge overflow")
    }
}

pub struct WeightPage<K: BatchData, V: BatchData> {
    pub(crate) selected: SelectedBlock<K, V>,
    pub(crate) range: std::ops::Range<usize>,
}
impl<K: BatchData, V: BatchData> ObjectBatch<K, V> {
    pub(super) async fn upload_index(
        store: &Arc<dyn ObjectStore>,
        schema: &str,
        data: IndexData<K, V>,
        limit: usize,
        cache: &BlockCache,
    ) -> Result<IndexUpload<K, V>> {
        let (packs, blocks) = data;
        let (mut root, packed) =
            super::index::build(schema, limit, &packs, &blocks, cache.upload.clone()).await?;
        super::work::spend(0).await;
        let decoded = super::bounded::encode(&root)?;
        ensure!(decoded.len() <= limit, "streaming index exceeds byte budget");
        super::work::spend(decoded.len()).await;
        let index = packed.compress(&decoded)?;
        drop(decoded);
        ensure!(index.len() <= limit, "compressed index exceeds byte budget");
        let head = root
            .inline
            .take()
            .map(|node| {
                let address = root.node.as_ref().context("missing generated node address")?;
                Authenticated::from_validated(Arc::new(node), address).map(Arc::new)
            })
            .transpose()?;
        if let Some(pack) = &root.pack {
            let packed =
                super::bounded::put(store, &pack.path, bytes::Bytes::from_owner(packed)).await?;
            super::index::warm(cache, &root, &packed).await?;
        }
        super::work::spend(index.len()).await;
        let digest = hash(&index);
        let reference = ObjectRef {
            path: format!("pgderive/batch/{digest}"),
            bytes: u64::try_from(index.len())?,
            hash: digest,
            schema: schema.to_owned(),
            namespace: None,
            blocks: None,
        };
        super::bounded::put(store, &reference.path, bytes::Bytes::from_owner(index)).await?;
        Ok((reference, root, head))
    }

    // Reachability scans use the same trusted size/hash boundary without decoding
    // application key/value types. They cannot infer liveness from object names alone.
    /// Reopen from a trusted catalog reference, validating the index and schema.
    /// Per-block integrity is checked lazily before exposing rows.
    ///
    /// # Errors
    /// Returns missing-object, invalid schema/index, or object-store errors.
    pub async fn open(
        store: Arc<dyn ObjectStore>,
        reference: ObjectRef,
        schema: &str,
    ) -> Result<Self> {
        Self::open_with_cache(store, reference, schema, Arc::new(BlockCache::new(0, 0))).await
    }
    /// Reopen with a shared bounded immutable block cache.
    ///
    /// # Errors
    /// Returns missing-object, invalid index/schema, or object-store failures.
    pub async fn open_with_cache(
        store: Arc<dyn ObjectStore>,
        reference: ObjectRef,
        schema: &str,
        cache: Arc<BlockCache>,
    ) -> Result<Self> {
        ensure!(reference.schema == schema, "batch schema mismatch");
        let mut index: Root<(K, V)> = reference.read_root(&store).await?;
        ensure!(index.schema == schema, "object schema mismatch");
        index.validate()?;
        if let Some(pack) = &index.pack {
            ensure!(
                pack.path == format!("pgderive/pack/{}", pack.digest()),
                "qualified index pack path"
            );
        }
        let rows = index.node.as_ref().map_or(0, |node| node.rows);
        let max_weight = index.node.as_ref().map_or(0, |node| node.max_weight);
        let head = index
            .inline
            .take()
            .map(|node| {
                let address = index.node.as_ref().context("missing inline address")?;
                Ok::<_, anyhow::Error>(Arc::new(Authenticated::from_validated(
                    Arc::new(node),
                    address,
                )?))
            })
            .transpose()?;
        let selection = reference.blocks.clone();
        let mut batch = Self {
            store,
            reference: Arc::new(reference),
            head,
            canonical_pack: false,
            index: Arc::new(index),
            rows,
            max_weight,
            cache,
            span: None,
        };
        if batch.head.is_none()
            && let Some(address) = &batch.index.node
        {
            batch.node(address).await?;
        }
        if let Some(range) = selection {
            batch.install_span(range).await?;
        }
        Ok(batch)
    }

    /// Coarse trusted catalog reference for this immutable run.
    #[must_use]
    pub fn reference(&self) -> &ObjectRef {
        &self.reference
    }
    pub(crate) const fn max_weight(&self) -> u64 {
        self.max_weight
    }
    pub(crate) fn key_bounds(&self) -> Option<(&K, &K)> {
        self.span.as_ref().map_or_else(
            || self.index.node.as_ref().map(|node| (&node.first.0, &node.last.0)),
            |span| Some((&span.first.0, &span.last.0)),
        )
    }
    pub(super) fn last_tuple(&self) -> Option<&(K, V)> {
        self.span.as_ref().map_or_else(
            || self.index.node.as_ref().map(|node| &node.last),
            |span| Some(&span.last),
        )
    }
    pub(crate) fn payload_bytes(&self) -> u64 {
        self.span.as_ref().map_or_else(
            || self.index.node.as_ref().map_or(0, |node| node.payload_bytes),
            |span| span.payload_bytes,
        )
    }
    pub(crate) const fn row_count(&self) -> usize {
        self.rows
    }
    pub(crate) fn share_cache(&mut self, cache: Arc<BlockCache>) {
        self.cache = cache;
    }
    pub(crate) fn same_reader(&self, other: &Self) -> bool {
        self.reference == other.reference
            && Arc::ptr_eq(&self.store, &other.store)
            && Arc::ptr_eq(&self.cache, &other.cache)
    }

    /// Estimated resident root and inline-node bytes; shared page cache is reported separately.
    /// Cloned readers share this metadata. This is a charge estimate, not allocator RSS.
    ///
    /// # Errors
    /// Returns an encoding or checked-size error.
    #[cfg(test)]
    pub fn resident_index_bytes(&self) -> Result<usize> {
        let root = super::bounded::encoded_len(self.index.as_ref())?;
        let span = self.span_charge()?;
        let head = self
            .head
            .as_ref()
            .map(|head| super::bounded::encoded_len(head.node()))
            .transpose()?
            .unwrap_or(0);
        // Keep charging the descriptor itself when its ownership is shared.
        let metadata = std::mem::size_of::<Self>() - std::mem::size_of::<Arc<ObjectRef>>()
            + std::mem::size_of::<ObjectRef>();
        root.checked_add(head)
            .and_then(|bytes| bytes.checked_mul(2))
            .and_then(|bytes| bytes.checked_add(span))
            .and_then(|bytes| bytes.checked_add(metadata))
            .and_then(|bytes| bytes.checked_add(self.head.as_ref().map_or(0, |head| head.charge())))
            .context("resident index charge overflow")
    }
    pub(crate) fn block_count(&self) -> usize {
        self.span.as_ref().map_or_else(
            || self.index.node.as_ref().map_or(0, |node| node.blocks),
            |span| span.range.len(),
        )
    }
    pub(super) async fn node(&self, address: &Address<(K, V)>) -> Result<SharedNode<K, V>> {
        let pack_bytes = self.index.pack.as_ref().map_or(address.length, |pack| pack.bytes);
        if self.index.node.as_ref().is_some_and(|root| root.hash == address.hash)
            && let Some(node) = &self.head
        {
            return node.checked(address, pack_bytes);
        }
        if let Some(hit) = self.cached_child(address)? {
            return Ok(hit);
        }
        self.fetch_node(address, vec![]).await
    }
    fn cached_child(&self, address: &Address<(K, V)>) -> Result<Option<SharedNode<K, V>>> {
        let pack = self.index.pack.as_ref().context("missing index pack")?;
        self.cache
            .index
            .get(&address.hash, address.length)?
            .map(|node| node.checked(address, pack.bytes))
            .transpose()
    }
    async fn fetch_node(
        &self,
        address: &Address<(K, V)>,
        siblings: Vec<super::index::Identity>,
    ) -> Result<SharedNode<K, V>> {
        let _flight = self.cache.index.flight(&address.hash).await;
        if let Some(hit) = self.cached_child(address)? {
            return Ok(hit);
        }
        let pack = self.index.pack.as_ref().context("missing index pack")?;
        let mut qualified = pack.clone();
        qualified.path = self.reference.child_path(&pack.path);
        let bytes = self
            .cache
            .read_index(&self.store, &qualified, (address, siblings), self.span.is_none())
            .await?;
        let decoded = super::compression::decode(&bytes)?;
        let node: SharedNode<K, V> = Arc::new(serde_json::from_slice(&decoded)?);
        let authenticated = Arc::new(Authenticated::new(node.clone(), address, pack.bytes)?);
        self.cache.index.insert(&address.hash, address.length, authenticated, decoded.len())?;
        Ok(node)
    }
    pub(super) async fn leaf(&self, ordinal: usize) -> Result<Leaf<(K, V)>> {
        if let Some(pages) = self.span.as_ref().and_then(|span| span.pages.as_ref()) {
            return pages.get(ordinal).cloned().context("invalid extent block ordinal");
        }
        let root = self.index.node.as_ref().context("empty object index")?;
        ensure!(ordinal < self.block_count(), "invalid block ordinal");
        let mut relative = ordinal + self.span.as_ref().map_or(0, |span| span.range.start);
        let node = self
            .descend(root, |children| super::index::ordinal_child(children, &mut relative))
            .await?
            .context("missing index leaf")?;
        let Node::Leaf(leaves) = node.as_ref() else { anyhow::bail!("expected leaf") };
        leaves.get(relative).cloned().context("missing index leaf")
    }
    async fn descend(
        &self,
        root: &Address<(K, V)>,
        mut select: impl FnMut(&[Address<(K, V)>]) -> Option<&Address<(K, V)>> + Send,
    ) -> Result<Option<SharedNode<K, V>>> {
        let mut node = self.node(root).await?;
        while let Node::Branch(children) = node.as_ref() {
            let Some(address) = select(children) else { return Ok(None) };
            if let Some(hit) = self.cached_child(address)? {
                node = hit;
            } else {
                // Do not pin a wide parent while the bounded group waits for I/O.
                let siblings = if self.span.is_none() && self.cache.encoded.is_none() {
                    super::index::reads::siblings(address, children)
                } else {
                    vec![]
                };
                let address = address.clone();
                drop(node);
                node = self.fetch_node(&address, siblings).await?;
            }
        }
        Ok(Some(node))
    }
    /// Object path and exact compressed byte range containing a selected block.
    ///
    /// # Errors
    /// Returns authenticated index-page I/O or validation errors.
    pub async fn block_range(
        &self,
        ordinal: usize,
    ) -> Result<Option<(String, std::ops::Range<u64>)>> {
        if ordinal >= self.block_count() {
            return Ok(None);
        }
        let leaf = self.leaf(ordinal).await?;
        Ok(Some((leaf.pack.path, leaf.block.range()?)))
    }

    #[cfg(test)]
    pub(crate) async fn tuple_weight(&self, tuple: &(K, V)) -> Result<i64> {
        let mut position = 0;
        let Some(page) = self.next_weight_page(&[tuple], &mut position).await? else {
            return Ok(0);
        };
        let rows = self.read_page(&page.selected).await?;
        Ok(rows.binary_search_by(|row| row.0.cmp(tuple)).ok().map_or(0, |index| rows[index].1))
    }
    pub(crate) async fn next_weight_page(
        &self,
        tuples: &[&(K, V)],
        position: &mut usize,
    ) -> Result<Option<WeightPage<K, V>>> {
        let Some(root) = self.index.node.as_ref() else {
            return Ok(None);
        };
        let remaining = tuples.get(*position..).context("invalid weight-page position")?;
        let Some(&last) = remaining.last() else { return Ok(None) };
        *position += remaining.partition_point(|tuple| *tuple < &root.first);
        while *position < tuples.len() {
            let Some(selected) = self.select_page(Seek::Weights(tuples[*position], last)).await?
            else {
                return Ok(None);
            };
            let block = &selected.leaf.block;
            let remaining = &tuples[*position..];
            let end = *position + remaining.partition_point(|tuple| *tuple <= &block.last);
            *position += remaining.partition_point(|tuple| *tuple < &block.first);
            while *position < end {
                let start = *position;
                *position += 1;
                if self.cache.may_contain_key(
                    &self.reference.schema,
                    &selected.leaf,
                    &tuples[start].0,
                )? {
                    *position = end;
                    return Ok(Some(WeightPage { selected, range: start..end }));
                }
            }
        }
        Ok(None)
    }
    pub(crate) const fn block_cache(&self) -> &Arc<BlockCache> {
        &self.cache
    }
    pub(crate) async fn key_page(&self, key: &K) -> Result<Option<SelectedBlock<K, V>>> {
        self.select_page(Seek::Key(key)).await
    }
    pub(super) async fn select_page(
        &self,
        seek: Seek<'_, K, V>,
    ) -> Result<Option<SelectedBlock<K, V>>> {
        let Some(root) = self.index.node.as_ref() else { return Ok(None) };
        let (first, last) =
            self.span.as_ref().map_or((&root.first, &root.last), |span| (&span.first, &span.last));
        if seek.before(last) || seek.past(first) {
            return Ok(None);
        }
        // A key can span many pages before this extent. Clamp the descent
        // to its first full tuple instead of seeking again by block ordinal.
        let clamp = self.span.is_some() && !seek.before(first);
        let before = |last: &(K, V)| if clamp { last < first } else { seek.before(last) };
        if let Some(span) = &self.span
            && let Some(pages) = &span.pages
        {
            return self.select_leaf(pages, span.range.start, &seek, before);
        }
        let mut ordinal = 0;
        let Some(node) = self
            .descend(root, |children| {
                let position = children.partition_point(|child| before(&child.last));
                let child = children.get(position)?;
                // The first possible subtree starts beyond every requested identity.
                if seek.past(&child.first) {
                    return None;
                }
                ordinal += children[..position].iter().map(|child| child.blocks).sum::<usize>();
                Some(child)
            })
            .await?
        else {
            return Ok(None);
        };
        let Node::Leaf(leaves) = node.as_ref() else { anyhow::bail!("expected leaf") };
        self.select_leaf(leaves, ordinal, &seek, before)
    }

    fn select_leaf(
        &self,
        leaves: &[Leaf<(K, V)>],
        ordinal: usize,
        seek: &Seek<'_, K, V>,
        before: impl Fn(&(K, V)) -> bool,
    ) -> Result<Option<SelectedBlock<K, V>>> {
        let position = leaves.partition_point(|leaf| before(&leaf.block.last));
        let Some(leaf) = leaves.get(position) else { return Ok(None) };
        let mut relative = ordinal + position;
        if let Some(span) = &self.span {
            ensure!(span.range.contains(&relative), "selected block outside extent");
            relative -= span.range.start;
        }
        if seek.past(&leaf.block.first) {
            return Ok(None);
        }
        if let Seek::Key(key) = seek
            && !self.may_contain_leaf(leaf, key)?
        {
            return Ok(None);
        }
        Ok(Some(SelectedBlock { ordinal: relative, owner: self.index.clone(), leaf: leaf.clone() }))
    }
    pub(crate) fn validate_page(&self, page: &SelectedBlock<K, V>) -> Result<()> {
        ensure!(
            Arc::ptr_eq(&self.index, &page.owner),
            "selected page belongs to a different reader"
        );
        Ok(())
    }
    pub(super) fn may_contain_leaf(&self, leaf: &Leaf<(K, V)>, key: &K) -> Result<bool> {
        let present = self.cache.may_contain_key(&self.reference.schema, leaf, key)?;
        #[cfg(test)]
        if present {
            self.cache.ranges.record_probe(&self.reference.schema, &leaf.pack.path, leaf, key)?;
        }
        Ok(present)
    }
    pub(crate) fn reserve_page(
        &self,
        page: &SelectedBlock<K, V>,
        plans: &mut Vec<super::ReadAhead>,
    ) -> Result<bool> {
        self.validate_page(page)?;
        self.reserve_leaf(&page.leaf, plans)
    }
    pub(crate) async fn read_page(
        &self,
        page: &SelectedBlock<K, V>,
    ) -> Result<Arc<Vec<Entry<K, V>>>> {
        self.validate_page(page)?;
        self.read_leaf(&page.leaf, true).await
    }
    fn reserve_leaf(&self, leaf: &Leaf<(K, V)>, plans: &mut Vec<super::ReadAhead>) -> Result<bool> {
        let block = &leaf.block;
        if block.length > 256 * 1024 {
            return Ok(false);
        }
        if self.cache.peek::<K, V>(&self.reference.schema, &block.hash)?.is_some() {
            return Ok(true);
        }
        if let Some(cache) = &self.cache.encoded
            && cache.may_contain(&block.hash)
        {
            return Ok(true);
        }
        let index =
            if let Some(index) = plans.iter().position(|plan| plan.shares(&self.cache.ranges)) {
                index
            } else {
                let Some(plan) = super::ReadAhead::new(self.cache.ranges.clone())? else {
                    return Ok(false);
                };
                plans.push(plan);
                plans.len() - 1
            };
        plans[index].reserve(
            &self.store,
            &leaf.pack,
            block.range()?,
            self.span.is_none() && leaf.dense_pack,
        )
    }
    async fn encoded(&self, leaf: &Leaf<(K, V)>, mode: Mode) -> Result<Vec<u8>> {
        let block = &leaf.block;
        let range = block.range()?;
        let ranges = &self.cache.ranges;
        if let Some(bytes) = ranges.cached(&self.cache, &leaf.pack, &range, &block.hash).await? {
            return Ok(bytes);
        }
        let bytes = if let Some(hit) = self.cache.scan_cover(&leaf.pack, &range)? {
            hit
        } else {
            ranges.read_with(&self.store, &leaf.pack, range.clone(), mode).await?
        };
        if !hash_matches(&bytes, &block.hash) {
            self.cache.invalidate_block(&leaf.pack, &range)?;
            anyhow::bail!("object block checksum mismatch");
        }
        if self.cache.admits_encoded()
            && let Some(cache) = &self.cache.encoded
        {
            cache.insert(&block.hash, &bytes);
        }
        ensure!(u64::try_from(bytes.len())? == block.length, "object range length mismatch");
        Ok(bytes)
    }
    pub(crate) async fn read(&self, ordinal: usize) -> Result<Arc<Vec<Entry<K, V>>>> {
        let leaf = self.leaf(ordinal).await?;
        self.read_leaf(&leaf, true).await
    }
    pub(super) async fn read_leaf(
        &self,
        leaf: &Leaf<(K, V)>,
        read_ahead: bool,
    ) -> Result<Arc<Vec<Entry<K, V>>>> {
        let mode = if read_ahead && self.span.is_none() && leaf.dense_pack {
            Mode::Window
        } else {
            Mode::Bypass
        };
        match self.load(leaf, mode).await? {
            Page::Full(rows) => Ok(rows),
            Page::Indexed(page) => {
                let rows = Arc::new(Self::materialize(&page.decoded, &page.offsets)?);
                self.cache.record_decode(0, rows.len())?;
                self.cache.pin(&rows, BlockCache::row_charge(&rows, page.len())?)?;
                Ok(rows)
            }
        }
    }
    pub(super) async fn load(&self, leaf: &Leaf<(K, V)>, mode: Mode) -> Result<Page<K, V>> {
        let block = &leaf.block;

        let schema = &self.reference.schema;
        if let Some(hit) = self.cache.get::<K, V>(schema, &block.hash)? {
            match &hit {
                Page::Full(rows) => Self::check_rows(rows, block)?,
                Page::Indexed(page) => page.check(schema, leaf)?,
            }
            return Ok(hit);
        }
        let bytes = self.encoded(leaf, mode).await?;
        let decoded = super::compression::decode(&bytes)?;
        let offsets = super::format::record_offsets(&decoded, block.rows)?;
        let proof = matches!(mode, Mode::Point | Mode::NextPoint)
            .then(|| super::cache::filter::identity(schema, leaf))
            .transpose()?;
        if let Some(identity) = proof
            && (self.canonical_pack || self.cache.verified(&identity)?)
        {
            let page = Arc::new(Indexed { decoded, offsets, identity });
            self.cache.record_decode(page.len(), 0)?;
            self.cache.pin(&page, page.charge())?;
            return Ok(Page::Indexed(page));
        }
        let rows = Arc::new(Self::materialize(&decoded, &offsets)?);
        validate(&rows)?;
        Self::check_rows(&rows, block)?;
        self.cache.record_decode(decoded.len(), rows.len())?;
        if let Some(identity) = proof
            && self.cache.admits_points()
        {
            let charge = BlockCache::row_charge(&rows, decoded.len())?;
            self.cache.pin(&rows, charge)?;
            self.cache.remember_keys(schema, &block.hash, &rows)?;
            let page = Indexed { decoded, offsets, identity };
            self.cache.insert_indexed::<K, V>(schema, block.hash.clone(), page, charge)?;
        } else {
            self.cache.insert(schema, block.hash.clone(), rows.clone(), decoded.len())?;
        }
        Ok(Page::Full(rows))
    }
    fn materialize(decoded: &[u8], offsets: &[usize]) -> Result<Vec<Entry<K, V>>> {
        let mut rows = Vec::with_capacity(offsets.len() - 1);
        for pair in offsets.windows(2) {
            rows.push(serde_json::from_slice(&decoded[pair[0] + 1..pair[1]])?);
        }
        Ok(rows)
    }
    fn check_rows(rows: &[Entry<K, V>], block: &Block<(K, V)>) -> Result<()> {
        ensure!(
            rows.len() == block.rows
                && rows.first().map(|row| &row.0) == Some(&block.first)
                && rows.last().map(|row| &row.0) == Some(&block.last),
            "block fences/count mismatch"
        );
        ensure!(
            rows.iter().map(|(_, weight)| weight.unsigned_abs()).max().unwrap_or(0)
                == block.max_weight,
            "block weight bound mismatch"
        );
        Ok(())
    }
}

impl<K: BatchData, V: BatchData> BatchReader for ObjectBatch<K, V> {
    type Key = K;
    type Val = V;
    type Cursor = Cursor<K, V>;
    async fn cursor(&self) -> Result<Cursor<K, V>> {
        Cursor::object(self.clone()).await
    }
}

pub fn valid_namespace(namespace: &str) -> bool {
    namespace.strip_prefix("pgderive/upload-v1/").is_some_and(|suffix| {
        !suffix.is_empty()
            && suffix.len() <= 160
            && suffix.bytes().all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
    })
}

#[cfg(test)]
#[path = "tests/codec.rs"]
mod tests;

pub(super) fn scoped_store(
    store: &Arc<dyn ObjectStore>,
    namespace: Option<&str>,
) -> Arc<dyn ObjectStore> {
    namespace.map_or_else(
        || store.clone(),
        |namespace| Arc::new(object_store::prefix::PrefixStore::new(store.clone(), namespace)),
    )
}

#[cfg(test)]
impl<K: BatchData, V: BatchData> ObjectBatch<K, V> {
    pub(super) async fn test_blocks(&self) -> Result<Vec<Block<(K, V)>>> {
        let mut blocks = Vec::new();
        for ordinal in 0..self.block_count() {
            blocks.push(self.leaf(ordinal).await?.block);
        }
        Ok(blocks)
    }
    pub(super) async fn test_packs(&self) -> Result<Vec<Pack>> {
        let mut packs = std::collections::BTreeSet::new();
        for ordinal in 0..self.block_count() {
            packs.insert(self.leaf(ordinal).await?.pack);
        }
        Ok(packs.into_iter().collect())
    }
    pub(super) fn test_block_mut(&mut self, ordinal: usize) -> Result<&mut Block<(K, V)>> {
        let head = self.head.as_mut().context("missing test index head")?;
        let Node::Leaf(leaves) = Arc::make_mut(head).test_node_mut() else {
            anyhow::bail!("test requires inline leaf");
        };
        let leaf = leaves.get_mut(ordinal).context("missing test leaf")?;
        leaf.fingerprint.take();
        Ok(&mut leaf.block)
    }
}

#[cfg(test)]
#[path = "tests/locations.rs"]
mod locations;

pub(super) enum Page<K, V> {
    Full(Arc<Vec<Entry<K, V>>>),
    Indexed(Arc<Indexed>),
}
