use mosaicod_core::types::{MetadataShape, MetadataType, Uuid};
use serde_json::Value;

use crate::Error;

/// Numbers from this absolute value on are integers, however they are written. The database
/// stores them without digits after the point, so they are read back as integers.
const FLOAT_LIMIT: f64 = 1e16;

/// Maximum length of a path, in bytes. Every path repeats the keys that contain it, so without
/// a limit a small document with a long key could give a huge shape.
const MAX_PATH_BYTES: usize = 256;

/// Returns the paths and types of the nodes of a metadata document.
///
/// Keys of nested objects are joined with a dot, the elements of an array are all listed
/// under `[*]`, and keys that look like identifiers are replaced by `*`. The root itself is
/// not listed. For example `{"logs": [{"id": 1}]}` gives `logs`, `logs[*]` and `logs[*].id`.
///
/// Paths longer than 256 bytes are left out, with everything inside them.
pub fn metadata_shape(document: &Value) -> MetadataShape {
    let mut shape = MetadataShape::default();
    visit(&mut shape, None, document);
    shape
}

/// Returns the paths and types of a metadata document given as JSON text, see
/// [`metadata_shape`].
///
/// # Errors
///
/// Returns `Error::DeserializationError` if the text is not valid JSON.
pub fn metadata_shape_from_text(document: &str) -> Result<MetadataShape, Error> {
    let value: Value =
        serde_json::from_str(document).map_err(|e| Error::DeserializationError(e.to_string()))?;
    Ok(metadata_shape(&value))
}

/// Adds `value` and everything inside it to the shape, unless its path is too long. The root
/// has no path and isn't added.
fn visit(shape: &mut MetadataShape, path: Option<String>, value: &Value) {
    if path
        .as_ref()
        .is_some_and(|path| path.len() > MAX_PATH_BYTES)
    {
        return;
    }

    match value {
        Value::Object(members) => {
            for (key, child) in members {
                let key = if is_identifier(key) {
                    "*"
                } else {
                    key.as_str()
                };
                let child_path = match &path {
                    Some(path) => format!("{path}.{key}"),
                    None => key.to_owned(),
                };
                visit(shape, Some(child_path), child);
            }
        }
        Value::Array(elements) => {
            let child_path = format!("{}[*]", path.as_deref().unwrap_or_default());
            for child in elements {
                visit(shape, Some(child_path.clone()), child);
            }
        }
        _ => {}
    }
    if let Some(path) = path {
        shape.insert(path, type_of(value));
    }
}

fn type_of(value: &Value) -> MetadataType {
    match value {
        Value::Null => MetadataType::Null,
        Value::Bool(_) => MetadataType::Boolean,
        Value::Number(n) => match n.as_f64() {
            Some(float) if n.is_f64() && float.abs() < FLOAT_LIMIT => MetadataType::Float,
            _ => MetadataType::Integer,
        },
        Value::String(_) => MetadataType::String,
        Value::Object(_) => MetadataType::Object,
        Value::Array(_) => MetadataType::Array,
    }
}

/// True for a UUID with dashes, 16 or more hexadecimal digits, or 8 or more decimal digits.
fn is_identifier(key: &str) -> bool {
    (key.len() == 36 && key.parse::<Uuid>().is_ok())
        || (key.len() >= 16 && key.bytes().all(|b| b.is_ascii_hexdigit()))
        || (key.len() >= 8 && key.bytes().all(|b| b.is_ascii_digit()))
}

#[cfg(test)]
mod tests {
    use mosaicod_core::types::MetadataType as Type;
    use serde_json::json;

    use super::*;

    fn shape_of(document: &Value) -> Vec<(String, Type)> {
        metadata_shape(document).into_iter().collect()
    }

    fn expected(fields: &[(&str, Type)]) -> Vec<(String, Type)> {
        fields
            .iter()
            .map(|(path, kind)| ((*path).to_owned(), *kind))
            .collect()
    }

    #[test]
    fn metadata_shape_lists_paths_and_types() {
        assert_eq!(
            shape_of(&json!({
                "a": {"b": [[1], [2.5]]},
                "c": [{"d": null}, {"d": true}],
                "e": 20.0,
                "f": -1e16
            })),
            expected(&[
                ("a", Type::Object),
                ("a.b", Type::Array),
                ("a.b[*]", Type::Array),
                ("a.b[*][*]", Type::Integer),
                ("a.b[*][*]", Type::Float),
                ("c", Type::Array),
                ("c[*]", Type::Object),
                ("c[*].d", Type::Null),
                ("c[*].d", Type::Boolean),
                ("e", Type::Float),
                ("f", Type::Integer),
            ])
        );

        for root in [json!(1), json!({})] {
            assert_eq!(shape_of(&root), expected(&[]), "{root}");
        }
        assert_eq!(shape_of(&json!(["a"])), expected(&[("[*]", Type::String)]));
        assert_eq!(
            shape_of(&json!({"": {"a": 1}})),
            expected(&[("", Type::Object), (".a", Type::Integer)])
        );

        // A path of 256 bytes is listed, a longer one is left out with what it contains
        let long = "x".repeat(250);
        assert_eq!(
            shape_of(&json!({ &long: {"short": 1, "longer": {"a": 1}} })),
            expected(&[
                (&long, Type::Object),
                (&format!("{long}.short"), Type::Integer),
            ])
        );

        for key in [
            "6F1C2A90-3B7E-4D55-9A41-0C8F2E7B1D23",
            "a3f91b77c0de4512",
            "20260101",
        ] {
            assert_eq!(
                shape_of(&json!({ key: {"v": 1} })),
                expected(&[("*", Type::Object), ("*.v", Type::Integer)]),
                "{key}"
            );
        }
        for key in ["robot_12", "2026", "abcdefghijklmnop"] {
            assert_eq!(
                shape_of(&json!({ key: 1 })),
                expected(&[(key, Type::Integer)]),
                "{key}"
            );
        }
    }
}
