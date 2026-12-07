use super::*;
use crate::engine::tests::store::Store;
use anyhow::Context as _;

fn owner(tenant: &str) -> Owner {
    Owner::Catalog {
        version: 1,
        tenant_id: tenant.into(),
        cluster: "cluster".into(),
        database: 1,
        schema: "catalog".into(),
        catalog_id: "immutable-id".into(),
        prefix: "shared/root".into(),
    }
}

#[tokio::test]
async fn same_catalog_claim_is_idempotent_but_foreign_tenant_is_rejected() -> Result<()> {
    let store = Store::unpaced();
    let path = Path::from(".pgderive-ownership/test.json");
    let expected = owner("alice");
    let (left, right) = tokio::join!(
        claim_marker(&store, &path, &expected, None),
        claim_marker(&store, &path, &expected, None)
    );
    left?;
    right?;
    let existing = read(&store, &path).await?;
    assert!(claim_marker(&store, &path, &owner("bob"), existing.as_ref()).await.is_err());
    assert_eq!(read(&store, &path).await?, Some(expected));
    Ok(())
}

#[tokio::test]
async fn parent_and_descendant_claims_have_exactly_one_winner() -> Result<()> {
    let store = Store::unpaced();
    let path = Path::from(".pgderive-ownership/test.json");
    let catalog = owner("alice");
    let branch = Owner::Branch { version: 1, prefix: "shared/root".into() };
    let (left, right) = tokio::join!(
        claim_marker(&store, &path, &catalog, None),
        claim_marker(&store, &path, &branch, None)
    );
    assert_ne!(left.is_ok(), right.is_ok());
    let saved = read(&store, &path).await?.context("missing winning claim")?;
    assert!(saved == catalog || saved == branch);
    Ok(())
}
