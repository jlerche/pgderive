//! Collation derivation for collatable scalar expressions.
use super::{ColumnRef, Name, Typed, Value};
use anyhow::{Context, Result, ensure};
use pg_query::protobuf as pg;

pub(in crate::compiler) fn bytewise(oid: u32) -> bool {
    crate::compiler::BYTEWISE_COLLATIONS.iter().any(|(_, value)| *value == oid)
}

pub(in crate::compiler) fn builtin_bytewise(name: &Name) -> Option<u32> {
    use crate::compiler::parser::expressions::builtin_name;
    let name = builtin_name(&name.0)?;
    crate::compiler::BYTEWISE_COLLATIONS
        .iter()
        .find_map(|(key, oid)| (*key == name).then_some(*oid))
}

pub(in crate::compiler) fn explicit_oid(name: &Name) -> Option<u32> {
    use crate::compiler::parser::expressions::builtin_name;
    if builtin_name(&name.0) == Some("default") { Some(100) } else { builtin_bytewise(name) }
}

pub(super) fn bind(
    clause: &pg::CollateClause,
    resolve: &impl Fn(&Name) -> Result<ColumnRef>,
    depth: usize,
) -> Result<Typed> {
    use crate::compiler::parser::expressions::optional;
    let mut input = super::bind(optional(clause.arg.as_deref())?, resolve, depth + 1)?;
    if input.oid == 0 {
        input = Typed::null_text();
    }
    explicit(clause, input.unknown_text())
}

// Some callers resolve leading collated unknowns in their own type context.
pub(super) fn explicit(clause: &pg::CollateClause, input: Typed) -> Result<Typed> {
    use crate::compiler::parser::expressions::names;
    let name = names(&clause.collname)?;
    let collation = explicit_oid(&name).context(
        "explicit text collation requires default or a supported pg_catalog bytewise collation",
    )?;
    ensure!(matches!(input.oid, 0 | 25 | 705 | 1043), "COLLATE requires a text or varchar operand");
    Ok(Typed { oid: input.oid, value: Value::Collate { input: Box::new(input), collation } })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, serde::Serialize)]
pub(in crate::compiler) enum Derivation {
    Implicit(u32),
    Explicit(u32),
    Indeterminate,
}

impl Derivation {
    pub(in crate::compiler) fn merge(self, other: Self) -> Result<Self> {
        Ok(match (self, other) {
            (Self::Explicit(left), Self::Explicit(right)) => {
                ensure!(left == right, "conflicting explicit text collations");
                Self::Explicit(left)
            }
            (Self::Explicit(oid), _) | (_, Self::Explicit(oid)) => Self::Explicit(oid),
            (Self::Implicit(left), Self::Implicit(right)) => {
                common(left, right).map_or(Self::Indeterminate, Self::Implicit)
            }
            _ => Self::Indeterminate,
        })
    }

    pub(in crate::compiler) fn oid(self) -> Result<u32> {
        match self {
            Self::Implicit(oid) | Self::Explicit(oid) => Ok(oid),
            Self::Indeterminate => anyhow::bail!("unresolved or conflicting text collations"),
        }
    }
}

impl Typed {
    pub(in crate::compiler) const fn explicit_collation(&self) -> bool {
        matches!(self.value, Value::Collate { .. })
    }

    pub(in crate::compiler) fn collation(
        &self,
        resolve: &impl Fn(&ColumnRef) -> Result<u32>,
    ) -> Result<u32> {
        self.derive_collation(resolve)?.oid()
    }

    pub(in crate::compiler) fn join_collation(
        &self,
        resolve: &impl Fn(&ColumnRef) -> Result<u32>,
    ) -> Result<u32> {
        let collation = self.derive_collation(resolve)?;
        ensure!(
            !matches!(collation, Derivation::Explicit(_)),
            "explicit COLLATE in ordinary join comparisons is unsupported"
        );
        collation.oid()
    }

    pub(in crate::compiler) fn derive_collation(
        &self,
        resolve: &impl Fn(&ColumnRef) -> Result<u32>,
    ) -> Result<Derivation> {
        use Derivation::{Explicit, Implicit, Indeterminate};
        let collatable = matches!(self.oid, 25 | 705 | 1009 | 1043);
        if let Value::Call(call) = &self.value {
            if let Some(collation) = call.result_collation {
                return Ok(collation);
            }
            let derived = collations(call.arguments.iter(), resolve)?;
            return Ok(if collatable { derived } else { Implicit(0) });
        }
        if !collatable {
            return Ok(Implicit(0));
        }
        match &self.value {
            Value::Column(column) | Value::Scalar { value: column, .. } => match resolve(column)? {
                0 => Ok(Indeterminate),
                collation => Ok(Implicit(collation)),
            },
            Value::Collate { input, collation } => {
                input.derive_collation(resolve)?;
                Ok(Explicit(*collation))
            }
            Value::Cast { input, .. } => {
                let derived = input.derive_collation(resolve)?;
                Ok(if matches!(input.oid, 25 | 1043 | 705) { derived } else { Implicit(100) })
            }
            Value::Coalesce(values) => collations(values.iter(), resolve),
            Value::NullIf { left, right } | Value::Concat { left, right } => {
                collations([left.as_ref(), right.as_ref()], resolve)
            }
            Value::SimpleCase(case) => collations(case.results(), resolve),
            Value::Case { branches, otherwise } => collations(
                std::iter::once(otherwise.as_ref()).chain(branches.iter().map(|(_, value)| value)),
                resolve,
            ),
            _ => Ok(Implicit(100)),
        }
    }
}
fn collations<'a>(
    values: impl IntoIterator<Item = &'a Typed>,
    resolve: &impl Fn(&ColumnRef) -> Result<u32>,
) -> Result<Derivation> {
    values.into_iter().try_fold(Derivation::Implicit(100), |result, value| {
        result.merge(value.derive_collation(resolve)?)
    })
}
pub(in crate::compiler) fn common(left: u32, right: u32) -> Result<u32> {
    ensure!(
        left == right || matches!(left, 0 | 100) || matches!(right, 0 | 100),
        "conflicting join text collations"
    );
    Ok(if right == 0 {
        left
    } else if matches!(left, 0 | 100) {
        right
    } else {
        left
    })
}
