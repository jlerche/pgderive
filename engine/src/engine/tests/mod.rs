pub mod retire;
pub mod store;

use crate::engine::plan::{Arrangement, Definition, Kind, Node, Source};

/// Uniform-schema positive fixtures keep their graph topology explicit.
pub fn definition<'a>(
    identity: (&str, &str),
    sources: &[&str],
    nodes: impl IntoIterator<Item = (&'a str, Kind, Vec<&'a str>)>,
    arrangements: &[(&str, &str)],
    outputs: &[&str],
) -> Definition {
    let (revision, schema) = identity;
    Definition {
        revision: revision.into(),
        sources: sources
            .iter()
            .map(|id| Source { id: (*id).into(), schema: schema.into() })
            .collect(),
        nodes: nodes
            .into_iter()
            .map(|(id, kind, inputs)| Node {
                id: id.into(),
                kind,
                inputs: inputs.into_iter().map(str::to_owned).collect(),
                schema: schema.into(),
            })
            .collect(),
        arrangements: arrangements
            .iter()
            .map(|(id, node)| Arrangement {
                id: (*id).into(),
                node: (*node).into(),
                schema: schema.into(),
            })
            .collect(),
        outputs: outputs.iter().map(|id| (*id).into()).collect(),
    }
}

/// Equal keys may have different serialized representations.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct Representative {
    pub id: i64,
    pub text: String,
}
impl PartialEq for Representative {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
    }
}
impl Eq for Representative {}
impl std::hash::Hash for Representative {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        std::hash::Hash::hash(&self.id, state);
    }
}
impl PartialOrd for Representative {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Representative {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.id.cmp(&other.id)
    }
}
