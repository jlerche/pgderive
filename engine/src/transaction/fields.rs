//! Keep a row's typically few fields contiguous and in canonical name order.
use super::Row;
use litemap::LiteMap;
use serde::{
    Deserialize, Deserializer, Serialize, Serializer,
    de::{MapAccess, Visitor},
};
use std::ops::{Deref, DerefMut};

type Map = LiteMap<String, Option<String>>;
type Field = (String, Option<String>);

/// Sorted, nullable SQL fields. Even an empty row encodes as a JSON object.
#[derive(Clone, Debug, Default, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct Fields(Map);
impl Fields {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
}

impl Deref for Fields {
    type Target = Map;
    fn deref(&self) -> &Map {
        &self.0
    }
}
impl DerefMut for Fields {
    fn deref_mut(&mut self) -> &mut Map {
        &mut self.0
    }
}
impl<const N: usize> From<[Field; N]> for Row {
    fn from(rows: [Field; N]) -> Self {
        rows.into_iter().collect()
    }
}
impl FromIterator<Field> for Fields {
    fn from_iter<I: IntoIterator<Item = Field>>(iter: I) -> Self {
        let iter = iter.into_iter();
        // JSON objects have no length hint. A singleton should not keep a
        // geometrically grown vector for every decoded row.
        let mut fields = Map::with_capacity(iter.size_hint().0.max(1));
        fields.extend(iter);
        Self(fields)
    }
}
impl IntoIterator for Fields {
    type Item = Field;
    type IntoIter = <Map as IntoIterator>::IntoIter;
    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}
impl<'a> IntoIterator for &'a Fields {
    type Item = (&'a String, &'a Option<String>);
    type IntoIter = <&'a Map as IntoIterator>::IntoIter;
    fn into_iter(self) -> Self::IntoIter {
        self.0.iter()
    }
}
impl Serialize for Fields {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_map(self)
    }
}
impl<'de> Deserialize<'de> for Fields {
    fn deserialize<D: Deserializer<'de>>(decoder: D) -> Result<Self, D::Error> {
        struct Object;
        impl<'de> Visitor<'de> for Object {
            type Value = Fields;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("SQL row object")
            }
            fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Fields, M::Error> {
                std::iter::from_fn(|| map.next_entry().transpose()).collect()
            }
        }
        decoder.deserialize_map(Object)
    }
}

#[cfg(test)]
impl std::ops::Index<&str> for Fields {
    type Output = Option<String>;
    fn index(&self, key: &str) -> &Self::Output {
        &self.0[&key.to_owned()]
    }
}
