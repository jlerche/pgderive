//! Contextual literal binding and native values for the shared scalar IR.
use super::{ColumnRef, Typed, Value};
use crate::{compiler::value, transaction::Row};
use anyhow::{Context, Result, ensure};
impl Typed {
    pub(in crate::compiler) const fn column(column: ColumnRef) -> Self {
        Self { oid: column.oid, value: Value::Column(column) }
    }
    pub(super) fn predicate_literal(self, oid: u32) -> Result<Self> {
        let text = match self.value {
            Value::Literal(None) => None,
            Value::Literal(Some(value)) if matches!(oid, 20 | 21 | 23) => {
                return Ok(Self { oid: self.oid, value: Value::Literal(Some(value)) });
            }
            Value::Literal(Some(value)) if oid == 1700 => Some(value.to_string()),
            Value::Encoded(value) if self.oid == 16 && oid == 16 => value,
            Value::Text(value) if matches!(oid, 16 | 20 | 21 | 23) => {
                return Self::contextual_literal(
                    Self { oid: self.oid, value: Value::Text(value) },
                    oid,
                );
            }
            Value::Text(value)
                if matches!(oid, 25 | 1043 | 1700 | 2950 | 1082 | 1114 | 1184 | 1186) =>
            {
                Some(value)
            }
            Value::Interval(value) if oid == 1186 => {
                return Ok(Self { oid, value: Value::Interval(value) });
            }
            _ => anyhow::bail!("SQL type: literal does not match native column"),
        };
        let text = text.map(|text| value::literal_text(oid, &text)).transpose()?;
        Ok(Self { oid, value: Value::Encoded(text) })
    }
    pub(in crate::compiler) fn navigation_default(
        self,
        argument: u32,
    ) -> Result<(Option<String>, u32)> {
        Ok(match self.value {
            Value::Literal(None) => (None, argument),
            Value::Literal(Some(value)) => (Some(value.to_string()), self.oid),
            Value::Encoded(value) if self.oid == 16 => (value, 16),
            Value::Text(value) => {
                ensure!(
                    matches!(argument, 25 | 1043),
                    "string LAG/LEAD defaults require text/varchar; other input casts need typed expression lowering"
                );
                (Some(value), argument)
            }
            _ => anyhow::bail!("unsupported LAG/LEAD default"),
        })
    }
    pub(in crate::compiler) fn is_null(&self, rows: (&Row, &Row)) -> Result<bool> {
        if let Value::Column(column) = &self.value {
            return Ok((if column.right { rows.1 } else { rows.0 })
                .get(&column.name)
                .context(crate::engine::execution::PlanFault("compiled predicate column absent"))?
                .is_none());
        }
        Ok(self.native_pair(rows)?.is_none())
    }
    pub(in crate::compiler) fn lookup_remainder_input(&self) -> Option<&ColumnRef> {
        let Value::Binary { operation: super::Arithmetic::Remainder, left, right } = &self.value
        else {
            return None;
        };
        if !matches!(self.oid, 20 | 21 | 23) {
            return None;
        }
        right.as_integer_literal().filter(|divisor| *divisor != 0)?;
        left.as_column()
    }
    pub(in crate::compiler) const fn as_column(&self) -> Option<&ColumnRef> {
        match &self.value {
            Value::Column(column) => Some(column),
            Value::Unary { input, negative: false } => input.as_column(),
            _ => None,
        }
    }
    pub(in crate::compiler) fn integral_band_offset(&self) -> Option<(&ColumnRef, i64)> {
        use crate::compiler::capabilities::Arithmetic;
        let Value::Binary { operation, left, right } = &self.value else { return None };
        let Value::Cast { input, typmod: None } = &left.value else { return None };
        let column = input.as_column()?;
        if self.oid != 20 || left.oid != 20 || !matches!(column.oid, 21 | 23) {
            return None;
        }
        let offset = i64::from(i32::try_from(right.as_integer_literal()?).ok()?);
        match operation {
            Arithmetic::Add => Some((column, offset)),
            Arithmetic::Subtract => Some((column, -offset)),
            _ => None,
        }
    }

    pub(in crate::compiler) fn bound_modifier(&self) -> i32 {
        self.modifier(&|column| column.modifier)
    }
    pub(in crate::compiler) fn modifier(
        &self,
        resolve: &impl Fn(&ColumnRef) -> Option<i32>,
    ) -> i32 {
        match &self.value {
            Value::Column(column) | Value::Scalar { value: column, .. } => {
                resolve(column).unwrap_or(-1)
            }
            Value::Cast { typmod: Some(typmod), .. } => typmod.encoded(),
            Value::Collate { input, .. } => input.modifier(resolve),
            Value::Coalesce(values) => self.common_modifier(values.iter(), resolve),
            Value::SimpleCase(case) => self.common_modifier(case.results(), resolve),
            Value::Case { branches, otherwise } => self.common_modifier(
                std::iter::once(otherwise.as_ref()).chain(branches.iter().map(|(_, value)| value)),
                resolve,
            ),
            Value::NullIf { left, .. } => left.modifier(resolve),
            _ => -1,
        }
    }
    fn common_modifier<'a>(
        &self,
        mut results: impl Iterator<Item = &'a Self>,
        resolve: &impl Fn(&ColumnRef) -> Option<i32>,
    ) -> i32 {
        let Some(first) = results.next().filter(|value| value.oid == self.oid) else {
            return -1;
        };
        let modifier = first.modifier(resolve);
        if results.all(|value| value.oid == self.oid && value.modifier(resolve) == modifier) {
            modifier
        } else {
            -1
        }
    }
    pub(in crate::compiler) const fn as_integer_literal(&self) -> Option<i64> {
        match &self.value {
            Value::Literal(value) => *value,
            Value::Unary { input, negative: false } => input.as_integer_literal(),
            _ => None,
        }
    }
}
impl Typed {
    pub(in crate::compiler) const fn temporal(value: super::super::scalar::Temporal) -> Self {
        Self { oid: value.input.oid, value: Value::Temporal(value) }
    }
    pub(in crate::compiler) const fn shift(&self) -> Option<&(ColumnRef, i64)> {
        if let Value::Temporal(value) = &self.value { value.shift.as_ref() } else { None }
    }
}
impl Typed {
    pub(in crate::compiler) fn filtered(
        self,
        condition: crate::compiler::expression::Expr,
    ) -> Self {
        let otherwise = Self { oid: self.oid, value: Value::Literal(None) };
        Self {
            oid: self.oid,
            value: Value::Case {
                branches: vec![(condition, self)],
                otherwise: Box::new(otherwise),
            },
        }
    }
    pub(in crate::compiler) const fn null_text() -> Self {
        Self { oid: 25, value: Value::Literal(None) }
    }
    pub(in crate::compiler) const fn unknown_text(mut self) -> Self {
        if self.oid == 705 {
            self.oid = 25;
        }
        self
    }
}
