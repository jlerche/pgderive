use super::{batch, contract, row, settings};
use crate::{compiler::compile, worker::program::relational};
use anyhow::{Context, Result};

const SQL: &str = "SELECT b.auction,COUNT(*),COUNT(b.price),SUM(b.price),AVG(b.price) FROM source.bid b GROUP BY b.auction";

#[test]
fn authoritative_linear_plan_omits_input_and_changes_physical_identity() -> Result<()> {
    let native = contract();
    let compiled = compile(SQL, &native)?;
    let strict = relational::plan(&native, &compiled)?;
    let committed = relational::committed_plan(&native, &compiled)?;
    assert_eq!(strict.definition().arrangements.len(), 3);
    assert_eq!(committed.definition().arrangements.len(), 1);
    assert_eq!(committed.definition().arrangements[0].node, "statistics");
    assert_ne!(strict.definition().revision, committed.definition().revision);
    let joined = compile(
        "SELECT a.category,SUM(b.price) FROM source.auction a JOIN source.bid b ON a.id=b.auction GROUP BY a.category",
        &native,
    )?;
    let strict = relational::plan(&native, &joined)?;
    let committed = relational::committed_plan(&native, &joined)?;
    assert_ne!(strict.definition().revision, committed.definition().revision);
    assert_eq!(
        strict.definition().arrangements.len(),
        committed.definition().arrangements.len() + 2
    );

    Ok(())
}

#[tokio::test]
async fn restored_output_can_span_more_groups_than_one_tick() -> Result<()> {
    let native = contract();
    let compiled = compile(SQL, &native)?;
    let mut options = settings();
    options.limits.output_entries = 2;
    for build in [relational::build, relational::build_committed] {
        let mut query = build(&native, &compiled, &options)?;
        for id in ["1", "2", "3"] {
            let bid = row(&[("id", Some(id)), ("auction", Some(id)), ("price", None)]);
            let delta = batch(vec![("bid", bid, 1)]);
            let input = relational::inputs(&delta, compiled.relational(), query.time() + 1)?;
            let work = query.prepare(input).await?;
            query.commit(work)?;
        }
        let mut restored = build(&native, &compiled, &options)?;
        restored.restore_checkpoint(query.checkpoint()?).await?;
        assert_eq!(restored.materialize_output().await?.iter().count(), 3);
    }
    Ok(())
}

#[tokio::test]
async fn derived_output_rejects_a_checkpoint_with_the_same_operator_revision() -> Result<()> {
    let native = contract();
    let compiled =
        compile("SELECT b.auction,MIN(b.price) FROM source.bid b GROUP BY b.auction", &native)?;
    let options = settings();
    let strict = relational::build(&native, &compiled, &options)?;
    let mut committed = relational::build_committed(&native, &compiled, &options)?;
    assert_eq!(strict.plan().definition().revision, committed.plan().definition().revision);
    assert_ne!(strict.plan().identity(), committed.plan().identity());
    assert!(committed.plan().definition().arrangements.iter().all(|a| a.id != "output"));
    assert!(committed.restore_checkpoint(strict.checkpoint()?).await.is_err());
    Ok(())
}

#[tokio::test]
async fn projecting_away_the_group_key_retains_colliding_output_weights() -> Result<()> {
    let native = contract();
    let compiled = compile("SELECT COUNT(*) AS n FROM source.bid b GROUP BY b.auction", &native)?;
    let options = settings();
    let mut query = relational::build_committed(&native, &compiled, &options)?;
    let bid = |id| row(&[("id", Some(id)), ("auction", Some(id)), ("price", None)]);
    let rows = batch(vec![("bid", bid("1"), 1), ("bid", bid("2"), 1)]);
    let work = query.prepare(relational::inputs(&rows, compiled.relational(), 1)?).await?;
    query.commit(work)?;
    let mut restored = relational::build_committed(&native, &compiled, &options)?;
    restored.restore_checkpoint(query.checkpoint()?).await?;
    let groups = restored.snapshot().trace("statistics")?.materialize().await?;
    assert_eq!(groups.iter().count(), 2);
    for ((_, group), _) in groups.iter() {
        assert_eq!(group.get("@statistics").and_then(Option::as_deref), Some("1"));
    }
    let output = restored.snapshot().trace("output")?.materialize().await?;
    assert_eq!(output.iter().map(|(_, weight)| *weight).collect::<Vec<_>>(), [2]);
    Ok(())
}

#[tokio::test]
async fn source_statistics_match_strict_execution_across_moves_deletes_and_restart() -> Result<()> {
    let native = contract();
    let compiled = compile(SQL, &native)?;
    let options = settings();
    let mut strict = relational::build(&native, &compiled, &options)?;
    let mut committed = relational::build_committed(&native, &compiled, &options)?;
    let a = row(&[("id", Some("1")), ("auction", None), ("price", Some("-2"))]);
    let b = row(&[("id", Some("2")), ("auction", None), ("price", None)]);
    let c = row(&[("id", Some("3")), ("auction", Some("1")), ("price", Some("7"))]);
    let moved = row(&[("id", Some("1")), ("auction", Some("1")), ("price", Some("3"))]);
    let histories = [
        vec![("bid", a.clone(), 1), ("bid", b.clone(), 1), ("bid", c.clone(), 1)],
        vec![("bid", a, -1), ("bid", moved.clone(), 1)],
        vec![("bid", b, -1)],
        vec![("bid", c, -1), ("bid", moved, -1)],
        vec![],
    ];
    for updates in histories {
        let delta = batch(updates);
        let input = || relational::inputs(&delta, compiled.relational(), committed.time() + 1);
        let expected = strict.prepare(input()?).await?;
        let actual = committed.prepare(input()?).await?;
        assert_eq!(actual.output().batch, expected.output().batch);
        strict.commit(expected)?;
        committed.commit(actual)?;
        let checkpoint = committed.checkpoint()?;
        let mut restored = relational::build_committed(&native, &compiled, &options)?;
        restored.restore_checkpoint(checkpoint.clone()).await?;
        assert!(strict.restore_checkpoint(checkpoint).await.is_err());
        assert_eq!(restored.materialize_output().await?, strict.materialize_output().await?);
        committed = restored;
    }
    let before = serde_json::to_vec(&committed.checkpoint()?)?;
    let invalid =
        batch(vec![("bid", row(&[("id", Some("4")), ("auction", None), ("price", None)]), 2)]);
    assert!(
        committed
            .prepare(relational::inputs(&invalid, compiled.relational(), committed.time() + 1)?)
            .await
            .is_err()
    );
    assert_eq!(before, serde_json::to_vec(&committed.checkpoint()?)?);
    Ok(())
}

#[test]
fn complete_composite_keys_survive_rebinding_but_partial_keys_do_not() -> Result<()> {
    use crate::compiler::relational::{Binding, Node};
    let mut native = contract();
    native.relations[1].columns[1].primary = true;
    native.relations[1].columns[1].nullable = false;
    for (sql, optimized) in [
        (
            "SELECT x.auction,SUM(x.price) FROM (SELECT b.id,b.auction,b.price FROM source.bid b WHERE b.price>0) x GROUP BY x.auction",
            true,
        ),
        (
            "SELECT x.auction,SUM(x.price) FROM (SELECT b.auction,b.price FROM source.bid b) x GROUP BY x.auction",
            true,
        ),
        (
            "SELECT b.auction,SUM(b.price+1) FROM source.bid b WHERE b.price>0 GROUP BY b.auction",
            true,
        ),
    ] {
        let compiled = compile(sql, &native)?;
        let plan = relational::committed_plan(&native, &compiled)?;
        assert_eq!(
            plan.definition().revision.starts_with("source-key-statistics-v10:"),
            optimized,
            "{sql}"
        );
    }
    // Flattened simple subqueries keep hidden source identity in canonical rows.
    // Exercise a true projection boundary explicitly, including partial PK loss.
    for (keep, optimized) in
        [(vec!["id", "auction", "price"], true), (vec!["auction", "price"], false)]
    {
        let mut compiled = compile(SQL, &native)?;
        let fields = native.relations[1]
            .columns
            .iter()
            .filter(|column| keep.contains(&column.name.as_str()))
            .map(|column| {
                let input = crate::compiler::ColumnRef {
                    name: crate::compiler::relational::field(0, &column.name),
                    right: false,
                    oid: column.oid,
                    nullable: column.nullable,
                    collation: 0,
                    modifier: None,
                };
                Binding { output: input.clone(), input }
            })
            .collect();
        let source = match &compiled.relational.nodes[0] {
            Node::Source { id, .. } => id.clone(),
            _ => anyhow::bail!("missing fixture source"),
        };
        for node in &mut compiled.relational.nodes {
            if let Node::PartitionBy { input, .. } = node {
                *input = "key_boundary".into();
            }
        }
        compiled
            .relational
            .nodes
            .insert(1, Node::Rebind { id: "key_boundary".into(), input: source, fields });
        assert_eq!(
            relational::committed_plan(&native, &compiled)?
                .definition()
                .revision
                .starts_with("source-key-statistics-v10:"),
            optimized
        );
    }

    Ok(())
}

#[tokio::test]
async fn fixed_delta_cold_reads_do_not_grow_with_unrelated_source_rows() -> Result<()> {
    for oid in [20, 1700] {
        let mut native = contract();
        native.relations[1].columns[2].oid = oid;
        let sql = if oid == 1700 { SQL.replace(",AVG(b.price)", "") } else { SQL.into() };
        fixed_delta_reads(&native, &sql).await?;
    }
    Ok(())
}
async fn fixed_delta_reads(native: &crate::source::Contract, sql: &str) -> Result<()> {
    let compiled = compile(sql, native)?;
    let options = super::cold_settings(64);
    let mut measurements = Vec::new();
    for rows in [64, 1024, 8192] {
        let original = row(&[("id", Some("0")), ("auction", Some("0")), ("price", Some("1"))]);
        let initial = batch(
            (0..rows)
                .map(|id| {
                    (
                        "bid",
                        row(&[
                            ("id", Some(&id.to_string())),
                            ("auction", Some(&(id % 64).to_string())),
                            ("price", Some("1")),
                        ]),
                        1,
                    )
                })
                .collect(),
        );
        let mut query = super::cold_query(&compiled, &initial, |_| {
            relational::build_committed(native, &compiled, &options)
        })
        .await?;
        let delta = batch(vec![("bid", original, -1)]);
        let before = query.cache_stats()?.misses;
        let work = query.prepare(relational::inputs(&delta, compiled.relational(), 2)?).await?;
        let reads = query.cache_stats()?.misses - before;
        measurements.push(reads);
        query.commit(work)?;
    }
    assert!(measurements.iter().all(|reads| *reads == measurements[0]), "{measurements:?}");
    assert!(measurements[0] <= 8, "{measurements:?}");
    Ok(())
}

#[tokio::test]
async fn other_consumers_keep_certified_statistics_input_retained() -> Result<()> {
    use crate::compiler::relational::Node;
    let native = contract();
    let mut compiled =
        compile("SELECT b.auction,COUNT(*) FROM source.bid b GROUP BY b.auction", &native)?;
    let (input, spec) = compiled
        .relational
        .nodes
        .iter()
        .find_map(|node| {
            if let Node::Statistics { input, spec, .. } = node {
                Some((input.clone(), spec.clone()))
            } else {
                None
            }
        })
        .ok_or_else(|| anyhow::anyhow!("missing fixture statistics"))?;
    let position = compiled.relational.nodes.len() - 1;
    compiled.relational.nodes.insert(
        position,
        Node::Partition { id: "other_consumer".into(), input: input.clone(), spec },
    );
    let output_parent = match compiled.relational.nodes.last_mut() {
        Some(Node::Output { input, .. }) => std::mem::replace(input, "combined".into()),
        _ => anyhow::bail!("missing fixture output"),
    };
    compiled.relational.nodes.insert(
        position + 1,
        Node::Union { id: "combined".into(), left: output_parent, right: "other_consumer".into() },
    );
    let options = settings();
    let mut query = relational::build_committed(&native, &compiled, &options)?;
    assert!(query.plan().definition().arrangements.iter().any(|member| member.node == input));
    let original = row(&[("id", Some("1")), ("auction", None), ("price", Some("7"))]);
    for updates in [vec![("bid", original.clone(), 1)], vec![("bid", original, -1)]] {
        let delta = batch(updates);
        let prepared = query
            .prepare(relational::inputs(&delta, compiled.relational(), query.time() + 1)?)
            .await?;
        query.commit(prepared)?;
        let checkpoint = query.checkpoint()?;
        let mut restored = relational::build_committed(&native, &compiled, &options)?;
        restored.restore_checkpoint(checkpoint).await?;
        query = restored;
    }
    Ok(())
}

#[tokio::test]
async fn joined_statistics_match_strict_cross_terms_and_cold_restart() -> Result<()> {
    let native = contract();
    let compiled = compile(
        "SELECT a.category,COUNT(*),SUM(b.price) FROM source.auction a JOIN source.bid b ON a.id=b.auction GROUP BY a.category",
        &native,
    )?;
    let options = settings();
    let mut strict = relational::build(&native, &compiled, &options)?;
    let mut committed = relational::build_committed(&native, &compiled, &options)?;
    let auction = |id, category| row(&[("id", Some(id)), ("category", Some(category))]);
    let bid =
        |id, auction, price| row(&[("id", Some(id)), ("auction", Some(auction)), ("price", price)]);
    let a = auction("1", "a");
    let moved = auction("1", "c");
    let b = auction("2", "b");
    let first = bid("1", "1", Some("7"));
    let changed = bid("1", "2", Some("9"));
    let second = bid("2", "1", None);
    for updates in [
        vec![
            ("auction", a.clone(), 1),
            ("auction", b.clone(), 1),
            ("bid", first.clone(), 1),
            ("bid", second.clone(), 1),
        ],
        vec![
            ("auction", a, -1),
            ("auction", moved.clone(), 1),
            ("bid", first, -1),
            ("bid", changed.clone(), 1),
        ],
        vec![("auction", b.clone(), -1)],
        vec![("auction", b, 1), ("bid", second, -1)],
        vec![("auction", moved, -1), ("bid", changed, -1)],
    ] {
        let delta = batch(updates);
        let time = committed.time() + 1;
        let expected =
            strict.prepare(relational::inputs(&delta, compiled.relational(), time)?).await?;
        let actual =
            committed.prepare(relational::inputs(&delta, compiled.relational(), time)?).await?;
        assert_eq!(actual.output().batch, expected.output().batch);
        strict.commit(expected)?;
        committed.commit(actual)?;
        let checkpoint = committed.checkpoint()?;
        let mut restored = relational::build_committed(&native, &compiled, &options)?;
        restored.restore_checkpoint(checkpoint).await?;
        assert_eq!(restored.materialize_output().await?, strict.materialize_output().await?);
        committed = restored;
    }
    Ok(())
}

#[tokio::test]
async fn certified_statistics_match_strict_when_rows_project_to_one_tuple() -> Result<()> {
    let mut native = contract();
    native.relations[0].columns[2].oid = 23;
    native.relations[0].columns[2].collation = 0;
    let left = |id: &str| row(&[("id", Some(id)), ("category", Some("c")), ("other", Some("1"))]);
    let right = |id: &str, auction: &str| {
        row(&[("id", Some(id)), ("auction", Some(auction)), ("price", None)])
    };
    let histories = [
        vec![
            ("auction", left("1"), 1),
            ("auction", left("2"), 1),
            ("bid", right("1", "1"), 1),
            ("bid", right("2", "2"), 1),
            ("bid", right("4", "1"), 1),
        ],
        vec![("auction", left("3"), 1), ("bid", right("3", "3"), 1)],
        vec![("bid", right("2", "2"), -1)],
        vec![("auction", left("1"), -1), ("bid", right("1", "1"), -1)],
        vec![("auction", left("2"), -1), ("auction", left("3"), -1)],
    ];
    for sql in [
        "SELECT category,COUNT(*) AS n FROM source.auction GROUP BY category",
        "SELECT d.category,COUNT(*) AS n FROM (SELECT category FROM source.auction) d GROUP BY d.category",
        "SELECT d.r,COUNT(*) AS n FROM (SELECT other/2 AS r FROM source.auction) d GROUP BY d.r",
        "WITH c AS (SELECT category FROM source.auction) SELECT category,COUNT(*) AS n FROM c GROUP BY category",
        "SELECT a.category,COUNT(*) AS n FROM source.auction a JOIN source.bid b ON a.id=b.auction GROUP BY a.category",
        "SELECT a.category,COUNT(*) AS n FROM source.auction a JOIN source.bid b ON a.other=b.auction GROUP BY a.category",
        "SELECT a.category,COUNT(*) AS n FROM source.auction a LEFT JOIN source.bid b ON a.id=b.auction GROUP BY a.category",
        "SELECT u.g,COUNT(*) AS n FROM (SELECT other AS g FROM source.auction UNION SELECT auction FROM source.bid) u GROUP BY u.g",
    ] {
        let compiled = compile(sql, &native)?;
        assert_ne!(
            relational::plan(&native, &compiled)?.definition().revision,
            relational::committed_plan(&native, &compiled)?.definition().revision,
            "{sql}"
        );
        let options = settings();
        let mut strict = relational::build(&native, &compiled, &options)?;
        let mut committed = relational::build_committed(&native, &compiled, &options)?;
        for updates in histories.clone() {
            let delta = batch(updates);
            let input = || relational::inputs(&delta, compiled.relational(), committed.time() + 1);
            let expected = strict.prepare(input()?).await.with_context(|| sql.to_owned())?;
            let actual = committed.prepare(input()?).await.with_context(|| sql.to_owned())?;
            assert_eq!(actual.output().batch, expected.output().batch, "{sql}");
            strict.commit(expected)?;
            committed.commit(actual)?;
        }
    }
    Ok(())
}
