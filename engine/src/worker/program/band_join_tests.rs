use super::*;
use crate::engine::{
    dataflow::{Arrangement, TimedBatch},
    execution::Limits,
    reader::BlockCache,
};
use object_store::memory::InMemory;
use std::sync::Arc;

fn left(id: i64) -> Row {
    [("a".into(), Some(id.to_string()))].into()
}
fn right(id: i64) -> Row {
    [("b".into(), Some(id.to_string()))].into()
}

async fn cold(rows: &Batch<Key, Row>, cache: Arc<BlockCache>) -> Result<TraceSnapshot<Key, Row>> {
    let writer =
        Arrangement::new(Arc::new(InMemory::new()), "band-locality".into(), 1)?.with_cache(cache);
    let initial = TimedBatch { time: 1, batch: rows.clone() };
    let snapshot = writer.stage(&writer.empty(), &initial).await?;
    writer.reopen(snapshot.manifest()?).await
}

#[tokio::test]
async fn fixed_bands_visit_only_matches_as_both_inputs_grow() -> Result<()> {
    for unrelated in [0, 64, 2048] {
        let cache = Arc::new(BlockCache::new(0, 0));
        let old_left = Batch::from_updates(
            std::iter::once(((key(10), left(1)), 2))
                .chain((0..unrelated).map(|i| ((key(-100 - i), left(20 + i)), 1))),
        )?;
        let old_right = Batch::from_updates(
            [((key(8), right(5)), 3), ((key(12), right(6)), 1)]
                .into_iter()
                .chain((0..unrelated).map(|i| ((key(100 + i), right(20 + i)), 1))),
        )?;
        let prior_left = cold(&old_left, cache.clone()).await?;
        let prior_right = cold(&old_right, cache.clone()).await?;
        let left_delta = Batch::from_updates([((key(11), left(2)), 1)])?;
        let right_delta =
            Batch::from_updates([((key(12), right(6)), -1), ((key(10), right(7)), 2)])?;
        let input = BinaryInput {
            left: &left_delta,
            right: &right_delta,
            prior_left: &prior_left,
            prior_right: &prior_right,
            limits: Limits::default(),
        };
        let before = cache.stats()?;
        let mut work = PartitionWork::new(32);
        let actual = evaluate(input, &mut work, [-2, 2]).await?;
        let after = cache.stats()?;
        assert_eq!(32 - work.remaining_for_test(), 9, "{unrelated}");
        assert!(after.misses - before.misses <= 3, "{unrelated}: {after:?}");
        assert!(after.index_reads - before.index_reads <= 32, "{unrelated}: {after:?}");
        assert_eq!(
            actual,
            Batch::from_updates([
                ((Key::default(), super::super::relational::joined_row(&left(1), &right(6))?), -2),
                ((Key::default(), super::super::relational::joined_row(&left(1), &right(7))?), 4),
                ((Key::default(), super::super::relational::joined_row(&left(2), &right(7))?), 2),
            ])?
        );
        // The runtime boundary also validates both complete input changes.
        let result = operator([-2, 2])
            .evaluate(
                &TimedBatch { time: 2, batch: (&left_delta, &right_delta) },
                (&prior_left, &prior_right),
                Limits::default(),
            )
            .await?;
        assert_eq!(result.batch, actual);
        let complete = cache.stats()?;
        assert!(complete.misses - after.misses <= 8, "{unrelated}: {complete:?}");
        assert!(complete.index_reads - after.index_reads <= 64, "{unrelated}: {complete:?}");
    }
    Ok(())
}

#[test]
fn only_two_total_integral_bounds_select_the_ordered_join() -> Result<()> {
    let native = crate::worker::tests::contract();
    let prefix =
        "SELECT a.id AS a_id,b.id AS b_id FROM source.auction a INNER JOIN source.bid b ON ";
    for (predicate, expected) in [
        ("b.price BETWEEN a.id::bigint - 2 AND a.id::bigint + 3", true),
        ("a.id::bigint + 3 >= b.price AND b.price >= a.id::bigint - 2", true),
        ("b.price BETWEEN a.id - 2 AND a.id + 3", false),
        ("b.price <= a.id::bigint - 2 AND b.price <= a.id::bigint + 3", false),
        ("b.price BETWEEN a.id::bigint - 2 AND a.id::bigint + 3 AND 1/b.auction>0", false),
    ] {
        let compiled = crate::compiler::compile(&format!("{prefix}{predicate}"), &native)?;
        assert_eq!(
            compiled.relational().nodes.iter().any(|node| matches!(
                node,
                crate::compiler::relational::Node::BandJoin { offsets: [-2, 3], .. }
            )),
            expected,
            "{predicate}"
        );
    }
    Ok(())
}
