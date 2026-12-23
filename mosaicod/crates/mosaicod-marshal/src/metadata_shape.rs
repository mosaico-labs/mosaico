use mosaicod_core::types::{MetadataShape, MetadataType};
use serde_json::Value;

/// Numbers from this absolute value on are integers, however they are written. The database
/// stores them without digits after the point, so they are read back as integers.
const FLOAT_LIMIT: f64 = 1e16;

/// Returns the paths and types of the nodes of a metadata document.
///
/// Keys of nested objects are joined with a dot, the elements of an array are all listed
/// under `[*]`, and keys that look like identifiers are replaced by `*`. The root itself is
/// not listed. For example `{"logs": [{"id": 1}]}` gives `logs`, `logs[*]` and `logs[*].id`.
pub fn metadata_shape(document: &Value) -> MetadataShape {
    let mut shape = MetadataShape::default();
    visit_children(&mut shape, None, document);
    shape
}

fn visit_children(shape: &mut MetadataShape, path: Option<&str>, value: &Value) {
    match value {
        Value::Object(members) => {
            for (key, child) in members {
                let key = if is_identifier(key) {
                    "*"
                } else {
                    key.as_str()
                };
                let child_path = match path {
                    Some(path) => format!("{path}.{key}"),
                    None => key.to_owned(),
                };
                visit(shape, child_path, child);
            }
        }
        Value::Array(elements) => {
            let child_path = format!("{}[*]", path.unwrap_or_default());
            for child in elements {
                visit(shape, child_path.clone(), child);
            }
        }
        _ => {}
    }
}

fn visit(shape: &mut MetadataShape, path: String, value: &Value) {
    visit_children(shape, Some(&path), value);
    shape.insert(path, type_of(value));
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
    let is_hex = |part: &str| part.bytes().all(|b| b.is_ascii_hexdigit());
    let is_uuid = || {
        let mut parts = key.split('-');
        [8, 4, 4, 4, 12]
            .into_iter()
            .all(|len| parts.next().is_some_and(|p| p.len() == len && is_hex(p)))
            && parts.next().is_none()
    };

    (key.len() >= 16 && is_hex(key))
        || (key.len() >= 8 && key.bytes().all(|b| b.is_ascii_digit()))
        || is_uuid()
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
                "f": 1e16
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
