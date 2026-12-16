//! Integral band join over ordered navigation keys and full weighted identities.
use super::relational::Key;
use crate::{
    compiler::ColumnRef,
    engine::{
        Batch,
        dataflow::{Binary, BinaryInput, PartitionWork, Project, WorkOutput},
        execution::Consolidator,
        trace::TraceSnapshot,
    },
    transaction::Row,
};
use anyhow::{Context, Result};
use num_bigint::BigInt;

fn key(value: i64) -> Key {
    Key::from([Some(format!("{:016x}", super::order::biased(value, false)))])
}

pub(super) fn input(column: &ColumnRef) -> Project<Key, Row, Key, Row> {
    let field = column.name.clone();
    Project::new(move |_: &Key, row: &Row| {
        row.get(&field)
            .context("missing band key")?
            .as_deref()
            .map(|value| Ok((key(value.parse()?), row.clone())))
            .transpose()
    })
}

pub(super) fn operator(offsets: [i64; 2]) -> Binary<Key, Row> {
    Binary::new(move |input, work| Box::pin(evaluate(input, work, offsets)))
}

async fn evaluate(
    input: BinaryInput<'_, Key, Row>,
    work: &mut PartitionWork,
    [lower, upper]: [i64; 2],
) -> Result<Batch<Key, Row>> {
    let mut output = Consolidator::new(input.limits)?;
    let forward = Probe { offsets: [lower, upper], reversed: false };
    let reverse = Probe { offsets: [-upper, -lower], reversed: true };
    forward.prior(input.left, input.prior_right, (work, &mut output)).await?;
    reverse.prior(input.right, input.prior_left, (work, &mut output)).await?;
    forward.cross(input.left, input.right, (work, &mut output))?;
    output.finish_batch()
}

struct Probe {
    offsets: [i64; 2],
    reversed: bool,
}

impl Probe {
    fn bounds(&self, origin: &Key) -> Result<[Key; 2]> {
        let token =
            origin.first().and_then(Option::as_deref).context("missing ordered band token")?;
        let biased = u64::from_str_radix(token, 16)?;
        let value = i64::from_be_bytes((biased ^ (1 << 63)).to_be_bytes());
        // Centers are int2/int4. Saturation in the inverse probe therefore
        // cannot introduce an out-of-domain center at an i64 endpoint.
        Ok(self.offsets.map(|offset| key(value.saturating_add(offset))))
    }

    async fn prior(
        &self,
        delta: &Batch<Key, Row>,
        prior: &TraceSnapshot<Key, Row>,
        (work, output): WorkOutput<'_, Key, Row>,
    ) -> Result<()> {
        for ((key, row), weight) in delta.iter() {
            work.charge(1)?;
            let [lower, upper] = self.bounds(key)?;
            let mut cursor = prior.range_cursor(&lower, &upper).await?;
            while let Some((_, other, coefficient)) = cursor.current() {
                self.emit((row, *weight), (other, coefficient), (work, output))?;
                cursor.advance().await?;
            }
        }
        Ok(())
    }

    fn cross(
        &self,
        left: &Batch<Key, Row>,
        right: &Batch<Key, Row>,
        (work, output): WorkOutput<'_, Key, Row>,
    ) -> Result<()> {
        for ((key, row), weight) in left.iter() {
            work.charge(1)?;
            let [lower, upper] = self.bounds(key)?;
            for ((_, other), coefficient) in
                right.key_range(|(key, _)| key < &lower, |(key, _)| key <= &upper)
            {
                self.emit((row, *weight), (other, *coefficient), (work, output))?;
            }
        }
        Ok(())
    }

    fn emit(
        &self,
        (a, wa): (&Row, i64),
        (b, wb): (&Row, i64),
        (work, output): WorkOutput<'_, Key, Row>,
    ) -> Result<()> {
        work.charge(1)?;
        let (left, right) = if self.reversed { (b, a) } else { (a, b) };
        let row = super::relational::joined_row(left, right)?;
        output.add((Key::default(), row), BigInt::from(wa) * wb)
    }
}

#[cfg(test)]
#[path = "band_join_tests.rs"]
mod tests;
