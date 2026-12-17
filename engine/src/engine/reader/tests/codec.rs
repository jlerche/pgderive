use super::{ObjectBatch, ObjectRef, hash};
use anyhow::Result;
use object_store::{ObjectStore, ObjectStoreExt as _, memory::InMemory, path::Path};
use std::sync::Arc;

async fn root(store: &Arc<dyn ObjectStore>, bytes: Vec<u8>) -> Result<ObjectRef> {
    raw_root(store, super::super::packing::Payload::new(None).compress(&bytes)?.to_vec()).await
}

async fn raw_root(store: &Arc<dyn ObjectStore>, bytes: Vec<u8>) -> Result<ObjectRef> {
    let reference = ObjectRef {
        path: format!("pgderive/batch/{}", hash(&bytes)),
        bytes: u64::try_from(bytes.len())?,
        hash: hash(&bytes),
        schema: "tuple".into(),
        namespace: None,
        blocks: None,
    };
    store.put(&Path::from(reference.path()), bytes.into()).await?;
    Ok(reference)
}

async fn append_byte(store: &Arc<dyn ObjectStore>, path: &Path) -> Result<()> {
    let mut extended = store.get(path).await?.bytes().await?.to_vec();
    extended.push(0);
    store.put(path, extended.into()).await?;
    Ok(())
}

#[tokio::test]
async fn gc_rejects_trailing_bytes_after_an_authenticated_index_pack() -> Result<()> {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let batch = crate::engine::Batch::from_updates((0..128).map(|key| ((key, key), 1)))?;
    let reference = ObjectBatch::write(store.clone(), &batch, "tuple", 1).await?;
    let root = reference.read_root::<serde_json::Value>(&store).await?;
    let pack = root.pack.ok_or_else(|| anyhow::anyhow!("expected external index"))?;
    assert_eq!(reference.dependencies(&store).await?.len(), 2);
    append_byte(&store, &Path::from(pack.path)).await?;
    assert!(reference.dependencies(&store).await.is_err());
    Ok(())
}

#[tokio::test]
async fn typed_and_gc_readers_reject_plain_and_oversized_roots() -> Result<()> {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let plain = br#"{"codec":"tuple","pack":null,"node":null,"inline":null}"#.to_vec();
    let old = root(&store, br#"{"schema":"tuple","pack":null,"node":null,"inline":null}"#.to_vec())
        .await?;
    assert!(ObjectBatch::<i64, i64>::open(store.clone(), old.clone(), "tuple").await.is_err());
    assert!(old.dependencies(&store).await.is_err());
    let valid = root(&store, plain.clone()).await?;
    ObjectBatch::<i64, i64>::open(store.clone(), valid.clone(), "tuple").await?;
    assert!(valid.dependencies(&store).await?.is_empty());
    append_byte(&store, &Path::from(valid.path())).await?;
    assert!(ObjectBatch::<i64, i64>::open(store.clone(), valid.clone(), "tuple").await.is_err());
    assert!(valid.dependencies(&store).await.is_err());
    let mut oversized = valid;
    oversized.bytes = u64::try_from(super::super::bounded::MAX_BYTES)? + 1;
    let raw = raw_root(&store, plain).await?;
    assert!(ObjectBatch::<i64, i64>::open(store.clone(), raw.clone(), "tuple").await.is_err());
    assert!(raw.dependencies(&store).await.is_err());
    let limit = |error: anyhow::Error| error.to_string() == "invalid index byte limit";
    assert!(
        ObjectBatch::<i64, i64>::open(store.clone(), oversized.clone(), "tuple")
            .await
            .is_err_and(limit)
    );
    assert!(oversized.dependencies(&store).await.is_err_and(limit));
    Ok(())
}

#[test]
fn root_identity_requires_exact_digest_and_namespace_boundary() -> Result<()> {
    let digest = hash(b"root");
    let path = format!("pgderive/batch/{digest}");
    let mut reference = ObjectRef {
        path: path.clone(),
        bytes: 1,
        hash: digest,
        schema: "tuple".into(),
        namespace: None,
        blocks: None,
    };
    reference.validate_identity()?;
    let namespace = "pgderive/upload-v1/exact";
    reference.qualify(namespace)?;
    reference.validate_identity()?;
    for invalid in [
        path.clone(),
        format!("{namespace}{path}"),
        format!("{namespace}//{path}"),
        format!("{namespace}-other/{path}"),
        format!("{namespace}/{path}/extra"),
        format!("{namespace}/pgderive/batch/{}", hash(b"other")),
    ] {
        reference.path = invalid;
        assert!(reference.validate_identity().is_err());
    }
    Ok(())
}

#[tokio::test]
async fn sole_format_rejects_old_layouts_and_plain_json() -> Result<()> {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let data = serde_json::to_vec(&vec![((1_i64, 2_i64), -3_i64)])?;
    let digest = hash(&data);
    let child = format!("pgderive/pack/{digest}");
    let index = serde_json::json!({"schema": "tuple", "packs":[{"path":child,"bytes":data.len(),"hash":digest}], "blocks": [{
        "pack":0, "offset": 0, "first": [1, 2], "last": [1, 2],
        "length": data.len(), "rows": 1, "max_weight": 3, "hash": digest
    }]});
    store.put(&Path::from(child), data.into()).await?;
    let reference = root(&store, serde_json::to_vec(&index)?).await?;
    assert!(
        ObjectBatch::<i64, i64>::open(store.clone(), reference.clone(), "tuple").await.is_err()
    );
    assert!(reference.dependencies(&store).await.is_err());
    for version in [1, 2, 3] {
        let mut old = index.clone();
        old["version"] = version.into();
        let invalid = root(&store, serde_json::to_vec(&old)?).await?;
        assert!(
            ObjectBatch::<i64, i64>::open(store.clone(), invalid.clone(), "tuple").await.is_err()
        );
        assert!(invalid.dependencies(&store).await.is_err());
        let mut old_path = reference.clone();
        old_path.path = format!("pgderive/batch-v{version}/{}", old_path.hash);
        assert!(
            ObjectBatch::<i64, i64>::open(store.clone(), old_path.clone(), "tuple").await.is_err()
        );
        assert!(old_path.dependencies(&store).await.is_err());
    }
    let mut missing = index.clone();
    missing["blocks"][0]
        .as_object_mut()
        .ok_or_else(|| anyhow::anyhow!("invalid block fixture"))?
        .remove("max_weight");
    let invalid = root(&store, serde_json::to_vec(&missing)?).await?;
    assert!(ObjectBatch::<i64, i64>::open(store.clone(), invalid.clone(), "tuple").await.is_err());
    assert!(invalid.dependencies(&store).await.is_err());
    let mut obsolete = index.clone();
    obsolete.as_object_mut().ok_or_else(|| anyhow::anyhow!("invalid fixture"))?.remove("packs");
    obsolete["blocks"][0]["path"] = "pgderive/block/old".into();
    let invalid = root(&store, serde_json::to_vec(&obsolete)?).await?;
    assert!(ObjectBatch::<i64, i64>::open(store.clone(), invalid, "tuple").await.is_err());
    let empty_old = root(&store, br#"{"schema":"tuple","blocks":[]}"#.to_vec()).await?;
    assert!(
        ObjectBatch::<i64, i64>::open(store.clone(), empty_old.clone(), "tuple").await.is_err()
    );
    assert!(empty_old.dependencies(&store).await.is_err());
    let mut obsolete = serde_json::to_value(reference)?;
    obsolete["index_offset"] = 0.into();
    assert!(serde_json::from_value::<ObjectRef>(obsolete).is_err());
    Ok(())
}

#[tokio::test]
async fn malformed_packed_ranges_fail_open_and_gc_dependency_discovery() -> Result<()> {
    use crate::engine::Batch;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let batch = Batch::from_updates((0..4).map(|n| ((n, n), 1)))?;
    let reference = ObjectBatch::write(store.clone(), &batch, "tuple", 1).await?;
    let index = serde_json::to_value(reference.read_root::<serde_json::Value>(&store).await?)?;
    let mut invalid = Vec::new();
    for (field, value) in [
        ("pack", 0),
        ("offset", u64::MAX),
        ("length", 0),
        ("rows", 65_537),
        ("max_weight", 0),
        ("max_weight", u64::MAX),
    ] {
        let mut bad = index.clone();
        bad["inline"]["Leaf"][0]["block"][field] = value.into();
        invalid.push(bad);
    }
    for (field, value) in [("file", "../unmanaged"), ("hash", "invalid")] {
        let mut bad = index.clone();
        bad["inline"]["Leaf"][0]["pack"][field] = value.into();
        invalid.push(bad);
    }
    let mut bad = index.clone();
    bad["node"]["max_weight"] = 0.into();
    invalid.push(bad);
    let mut bad = index.clone();
    bad["inline"] = serde_json::Value::Null;
    invalid.push(bad);
    let mut bad = index;
    bad["node"] = serde_json::Value::Null;
    invalid.push(bad);
    for mut index in invalid {
        // Recompute the inline identity so malformed authenticated structure reaches
        // the structural checks, rather than failing only the checksum boundary.
        if index["inline"].is_object() && index["node"].is_object() {
            let encoded = serde_json::to_vec(&index["inline"])?;
            index["node"]["hash"] = hash(&encoded).into();
            index["node"]["length"] = u64::try_from(encoded.len())?.into();
        }
        let reference = root(&store, serde_json::to_vec(&index)?).await?;
        assert!(
            ObjectBatch::<i32, i32>::open(store.clone(), reference.clone(), "tuple").await.is_err()
        );
        assert!(reference.dependencies(&store).await.is_err());
    }
    Ok(())
}

#[tokio::test]
async fn declared_weight_bound_is_rechecked_for_cold_and_cached_rows() -> Result<()> {
    use crate::engine::{Batch, reader::BlockCache};
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let reference = ObjectBatch::write(
        store.clone(),
        &Batch::from_updates([((1_i64, 2_i64), -7), ((3, 4), 1)])?,
        "tuple",
        2,
    )
    .await?;
    let mut object = ObjectBatch::<i64, i64>::open_with_cache(
        store,
        reference,
        "tuple",
        Arc::new(BlockCache::new(4096, 4)),
    )
    .await?;
    object.test_block_mut(0)?.max_weight = 1;
    assert!(object.read(0).await.is_err());
    assert_eq!(object.cache.stats()?.entries, 0);
    assert_eq!(object.cache.stats()?.filter_entries, 0);
    object.test_block_mut(0)?.max_weight = 7;
    object.read(0).await?;
    assert_eq!(object.tuple_weight(&(2, 0)).await?, 0);
    object.test_block_mut(0)?.max_weight = 8;
    assert!(object.tuple_weight(&(2, 0)).await.is_err());
    assert!(object.read(0).await.is_err());
    Ok(())
}

#[test]
fn framed_records_reject_arrays_missing_boundaries_and_wrong_counts() -> Result<()> {
    use super::super::format::record_offsets;
    let valid = b"\x1e[[1,2],1]\x1e[[2,3],-1]\n";
    let offsets = record_offsets(valid, 2)?;
    assert_eq!(&valid[offsets[1] + 1..offsets[2]], b"[[2,3],-1]");
    for (bytes, count) in [
        (&b"[[[1,2],1]]"[..], 1),
        (&valid[1..], 2),
        (&valid[..valid.len() - 1], 2),
        (valid, 1),
        (valid, 3),
        (valid, usize::MAX),
        (b"\x1e\x1e[]\n", 2),
        (b"\x1e[]\x1e\n", 2),
    ] {
        assert!(record_offsets(bytes, count).is_err());
    }
    Ok(())
}

#[tokio::test]
async fn escaped_record_separators_round_trip_in_point_and_full_reads() -> Result<()> {
    use crate::engine::trace::{Run, TraceSnapshot};
    use crate::engine::{Batch, reader::BlockCache};
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let cache = Arc::new(BlockCache::new(64 * 1024, 4));
    let key = "a\u{1e}\n雪".to_owned();
    let value = "x\\\"\n\u{1e}".to_owned();
    let rows = [((key.clone(), value.clone()), -3), (("b".into(), String::new()), 2)];
    let batch = Batch::from_updates(rows.clone())?;
    let object =
        ObjectBatch::write_resident(store, &batch, "framed", (None, 2), cache.clone()).await?;
    let trace =
        TraceSnapshot::empty().append_runs_validated(vec![Run::Object(object.clone())], 1)?;
    let cursor = trace.key_cursor(&key).await?;
    assert_eq!(cursor.current(), Some((&key, &value, -3)));
    assert_eq!(cache.stats()?.entries, 0);
    assert_eq!(object.read(0).await?.as_slice(), rows);
    Ok(())
}
