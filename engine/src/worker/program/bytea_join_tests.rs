//! Compiler-selected bytea keys through cold exact-key probes and all delta terms.
use super::{bindings, relational::Key};
use crate::{
    compiler::{ColumnRef, compile, native_key, relational::Node},
    engine::{
        Batch,
        dataflow::{Arrangement, Join, TimedBatch},
        execution::Limits,
        reader::BlockCache,
        trace::TraceSnapshot,
    },
    transaction::Row,
};
use anyhow::{Context, Result};
use object_store::memory::InMemory;
use std::sync::Arc;

const HOT: &str = r"\x80";

fn compiled_keys() -> Result<[ColumnRef; 2]> {
    let mut contract = crate::worker::tests::contract();
    contract.relations[0].columns[2].oid = 17;
    contract.relations[0].columns[2].collation = 0;
    contract.relations[1].columns[1].oid = 17;
    let compiled = compile(
        "SELECT a.id AS a_id,b.id AS b_id FROM source.auction a INNER JOIN source.bid b          ON a.other=b.auction",
        &contract,
    )?;
    let mut nodes = compiled.relational().nodes.iter().filter_map(|node| match node {
        Node::EquijoinKey { keys, .. } => Some(keys.as_slice()),
        _ => None,
    });
    let Some([left]) = nodes.next() else {
        anyhow::bail!("missing single left equijoin key");
    };
    let Some([right]) = nodes.next() else {
        anyhow::bail!("missing single right equijoin key");
    };
    assert!(nodes.next().is_none());
    assert_eq!((left.oid, right.oid), (17, 17));
    assert!(compiled.relational().nodes.iter().any(|node| matches!(node, Node::Join { .. })));
    assert!(!compiled.relational().nodes.iter().any(|node| matches!(node, Node::CrossKey { .. })));
    Ok([left.clone(), right.clone()])
}

fn row(column: &ColumnRef, id: usize, value: Option<String>) -> Row {
    let source = if column.name.starts_with("0:") { "0:id" } else { "1:id" };
    [(source.into(), Some(id.to_string())), (column.name.clone(), value)].into()
}

fn updates(
    column: &ColumnRef,
    time: u64,
    rows: impl IntoIterator<Item = (Row, i64)>,
) -> Result<TimedBatch<Batch<Key, Row>>> {
    assert_eq!(column.oid, 17);
    let batch =
        Batch::from_updates(rows.into_iter().map(|(row, weight)| ((Key::default(), row), weight)))?;
    bindings::key_by(std::slice::from_ref(column)).evaluate(&TimedBatch { time, batch })
}

async fn cold(
    input: &TimedBatch<Batch<Key, Row>>,
    cache: Arc<BlockCache>,
) -> Result<TraceSnapshot<Key, Row>> {
    let writer =
        Arrangement::new(Arc::new(InMemory::new()), "bytea-locality".into(), 1)?.with_cache(cache);
    let staged = writer.stage(&writer.empty(), input).await?;
    writer.reopen(staged.manifest()?).await
}

#[tokio::test]
async fn bytea_inner_join_cold_probe_work_is_bounded() -> Result<()> {
    let [left, right] = compiled_keys()?;
    for unrelated in [0, 64, 2048] {
        fixed_join(&left, &right, unrelated).await?;
    }
    Ok(())
}

async fn fixed_join(left: &ColumnRef, right: &ColumnRef, unrelated: usize) -> Result<()> {
    let cache = Arc::new(BlockCache::new(0, 0));
    let a = row(left, 1, Some(HOT.into()));
    let b = row(right, 1, Some(HOT.into()));
    let b2 = row(right, 2, Some(HOT.into()));
    let old_left = updates(
        left,
        1,
        [(a.clone(), 2), (row(left, 3, None), 1)]
            .into_iter()
            .chain((0..unrelated).map(|i| (row(left, i + 4, Some(format!(r"\x80{i:04x}"))), 1))),
    )?;
    let old_right = updates(
        right,
        1,
        [(b.clone(), 2), (b2.clone(), 1), (row(right, 3, None), 1)]
            .into_iter()
            .chain((0..unrelated).map(|i| (row(right, i + 4, Some(format!(r"\x7f{i:04x}"))), 1))),
    )?;
    let left_delta = updates(left, 2, [(a.clone(), -2), (row(left, 3, None), -1)])?;
    let right_delta = updates(right, 2, [(b.clone(), -2), (row(right, 3, None), -1)])?;
    assert_eq!((left_delta.batch.iter().len(), right_delta.batch.iter().len()), (1, 1));
    let prior_left = cold(&old_left, cache.clone()).await?;
    let prior_right = cold(&old_right, cache.clone()).await?;
    let inputs = (&left_delta, &right_delta);
    let priors = (&prior_left, &prior_right);
    let before = cache.stats()?;
    // Two left-delta matches, one right-delta match and one cross-term match.
    // Identical identities consolidate to fewer output rows than candidate pairs.
    let result = Join
        .evaluate_with_limits(inputs, priors, Limits { contributions: 4, ..Limits::default() })
        .await?;
    let after = cache.stats()?;
    let token = native_key(left, &a)?.context("expected non-NULL bytea key")?;
    let key = Key::from([Some(token)]);
    assert_eq!(
        result.batch,
        Batch::from_updates([((key.clone(), (a.clone(), b)), -4), ((key, (a, b2)), -2)])?
    );
    let failed = Join
        .evaluate_with_limits(inputs, priors, Limits { contributions: 3, ..Limits::default() })
        .await
        .err()
        .context("three contributions cannot accommodate four candidate pairs")?;
    assert!(format!("{failed:#}").contains("contribution limit exceeded"));
    let decoded = after.decoded_rows - before.decoded_rows;
    let misses = after.misses - before.misses;
    let gets = after.foreground_io.gets - before.foreground_io.gets;
    let index = after.index_reads - before.index_reads;
    eprintln!(
        "bytea join unrelated={unrelated}: candidates=4 decoded={decoded} misses={misses} gets={gets} index={index}"
    );
    assert!((3..=4).contains(&decoded), "{unrelated}: {after:?}");
    assert!((3..=4).contains(&misses), "{unrelated}: {after:?}");
    assert!((1..=4).contains(&gets), "{unrelated}: {after:?}");
    assert!(index <= 32, "{unrelated}: {after:?}");
    Ok(())
}
