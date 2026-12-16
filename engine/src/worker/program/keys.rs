//! Extend immutable SQL keys without mutating a shared prefix.
use super::relational::Key;

pub(super) fn suffixed(key: &Key, suffix: String) -> Key {
    key.iter().cloned().chain([Some(suffix)]).collect()
}

#[test]
fn suffix_extends_wire_identity() -> anyhow::Result<()> {
    let prefix = Key::from([None, Some("null".to_owned()), Some(String::new())]);
    let key = suffixed(&prefix, "λ".to_owned());
    assert!(prefix < key);
    let wire = r#"[null,"null","","λ"]"#.as_bytes();
    assert_eq!(serde_json::to_vec(&key)?, wire);
    assert_eq!(serde_json::from_slice::<Key>(wire)?, key);
    Ok(())
}
