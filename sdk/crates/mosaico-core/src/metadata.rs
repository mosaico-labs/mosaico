//! The user metadata of sequences and topics: the JSON object to attach to them, and the text read
//! back from the server, which is parsed when it is first needed.

use std::collections::BTreeMap;
use std::string::FromUtf8Error;
use std::sync::OnceLock;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use serde_json::{Map, Value};

use crate::error::{Error, ErrorKind, Result};

mod finite;

/// User-defined metadata attached to a sequence or to a topic: a JSON object.
///
/// Build it with [`Self::new`] and [`Self::insert`], from any [`Serialize`] value with
/// [`Self::from_serialize`], or from JSON text with [`Self::from_json`] or [`str::parse`].
/// Pass it to [`MosaicoClient::sequence_create`] or [`SequenceWriter::topic_create`], and
/// filter on it in queries with [`QuerySequence::with_user_metadata`] and
/// [`QueryTopic::with_user_metadata`], which reach nested keys with dotted paths.
///
/// Every key, at every level of nesting and also in the objects inside arrays, must be
/// non-empty, must not contain `--`, and may use only ASCII letters, digits, spaces, `_` and
/// `-`. Numbers must be finite, since JSON cannot hold NaN or infinity. These rules are checked
/// when the metadata is built, and deserializing it with serde checks the keys too. Metadata
/// read back from the server is returned as it is stored, without these checks.
///
/// Two values are equal when their JSON objects are equal, whatever text they were parsed from.
///
/// [`Self::to_json`] gives the JSON text that is sent to the server. Metadata parsed with
/// [`Self::from_json`] or [`str::parse`], or read from the server, keeps the original text of
/// each top-level value until that key is replaced or removed, so integers too large for 64
/// bits keep their exact digits there. [`Self::get`], [`Self::as_map`], equality and serde
/// work on the parsed [`Value`]s, which hold such integers as floating-point numbers.
///
/// # Examples
///
/// ```
/// use mosaico_core::UserMetadata;
///
/// let mut metadata = UserMetadata::new();
/// metadata.insert("robot", "demo")?;
/// metadata.insert("rate hz", 100)?;
/// assert_eq!(metadata.get("rate hz").and_then(|rate| rate.as_u64()), Some(100));
/// assert!(metadata.insert("rate.hz", 100).is_err());
///
/// let parsed = UserMetadata::from_json(r#"{"robot": "demo", "rate hz": 100}"#)?;
/// assert_eq!(parsed, metadata);
/// # Ok::<(), mosaico_core::Error>(())
/// ```
///
/// [`MosaicoClient::sequence_create`]: crate::MosaicoClient::sequence_create
/// [`SequenceWriter::topic_create`]: crate::SequenceWriter::topic_create
/// [`QuerySequence::with_user_metadata`]: crate::QuerySequence::with_user_metadata
/// [`QueryTopic::with_user_metadata`]: crate::QueryTopic::with_user_metadata
#[derive(Debug, Clone, Default)]
pub struct UserMetadata {
    map: Map<String, Value>,
    text: Option<String>,
    raw: BTreeMap<String, Box<RawValue>>,
}

impl PartialEq for UserMetadata {
    fn eq(&self, other: &Self) -> bool {
        self.map == other.map
    }
}

impl Eq for UserMetadata {}

impl Serialize for UserMetadata {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        self.map.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for UserMetadata {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        let map = Map::deserialize(deserializer)?;
        Self::try_from(map).map_err(serde::de::Error::custom)
    }
}

impl UserMetadata {
    /// Creates empty metadata, whose JSON text is `{}`.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates metadata from any value that serializes to a JSON object, such as a struct or a
    /// map with string keys.
    ///
    /// # Errors
    ///
    /// [`ErrorKind::InvalidArgument`] when the value cannot be converted to JSON, is not a JSON
    /// object, holds an invalid key, or holds a NaN or infinite number.
    pub fn from_serialize<T: Serialize + ?Sized>(value: &T) -> Result<Self> {
        let json = serde_json::to_value(value).map_err(|e| {
            Error::invalid_argument(format!("user metadata cannot be converted to JSON: {e}"))
        })?;
        let metadata = Self::try_from(json)?;
        check_finite(value, "")?;
        Ok(metadata)
    }

    /// Parses metadata from JSON text that holds a JSON object.
    ///
    /// The text is kept: [`Self::to_json`] returns it unchanged until the metadata is modified,
    /// and after a change it still writes each top-level value that was not replaced or
    /// removed with its original text. Integers too large for 64 bits therefore keep their
    /// exact digits.
    ///
    /// # Errors
    ///
    /// [`ErrorKind::InvalidArgument`] when the text is not valid JSON, is not a JSON object, or
    /// holds an invalid key.
    pub fn from_json(text: &str) -> Result<Self> {
        let value: Value = serde_json::from_str(text).map_err(|e| {
            Error::invalid_argument(format!("user metadata is not valid JSON: {e}"))
        })?;
        let mut metadata = Self::try_from(value)?;
        metadata.text = Some(text.to_owned());
        Ok(metadata)
    }

    /// Inserts a top-level key with a value, and returns the previous value of the key, if any.
    ///
    /// The value can be anything that serializes to JSON, including nested objects and arrays.
    ///
    /// # Errors
    ///
    /// [`ErrorKind::InvalidArgument`] when the key or a key nested in the value is not valid,
    /// when the value cannot be converted to JSON, or when it holds a NaN or infinite number.
    /// The metadata is then unchanged.
    pub fn insert(
        &mut self,
        key: impl Into<String>,
        value: impl Serialize,
    ) -> Result<Option<Value>> {
        let key = key.into();
        let json = serde_json::to_value(&value).map_err(|e| {
            Error::invalid_argument(format!(
                "user metadata '{key}' cannot be converted to JSON: {e}"
            ))
        })?;
        if !valid_key(&key) {
            return Err(invalid_key(&key));
        }
        check_value(&json, &key)?;
        check_finite(&value, &key)?;
        self.changed(&key);
        Ok(self.map.insert(key, json))
    }

    /// Removes a top-level key and returns its value, or `None` when the key is absent.
    pub fn remove(&mut self, key: &str) -> Option<Value> {
        let removed = self.map.remove(key);
        if removed.is_some() {
            self.changed(key);
        }
        removed
    }

    fn changed(&mut self, key: &str) {
        if let Some(text) = self.text.take() {
            self.raw = serde_json::from_str(&text).unwrap_or_default();
        }
        self.raw.remove(key);
    }

    /// Returns the value of a top-level key, or `None` when the key is absent.
    ///
    /// The key is not a path: read nested values through the returned [`Value`].
    #[must_use]
    pub fn get(&self, key: &str) -> Option<&Value> {
        self.map.get(key)
    }

    /// Returns the number of top-level keys.
    #[must_use]
    pub fn len(&self) -> usize {
        self.map.len()
    }

    /// Returns `true` when the metadata has no keys.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    /// Returns the JSON object as a map.
    #[must_use]
    pub fn as_map(&self) -> &Map<String, Value> {
        &self.map
    }

    /// Returns the JSON object as a map, consuming the metadata.
    #[must_use]
    pub fn into_map(self) -> Map<String, Value> {
        self.map
    }

    /// Deserializes the metadata into a `T`, such as a struct with the expected keys.
    ///
    /// # Errors
    ///
    /// [`ErrorKind::Schema`] when the metadata does not match `T`.
    pub fn deserialize_as<T: DeserializeOwned>(&self) -> Result<T> {
        T::deserialize(&self.map)
            .map_err(|e| Error::schema(format!("user metadata does not match the type: {e}")))
    }

    /// Returns the metadata as JSON text, the text that is sent to the server.
    ///
    /// For metadata parsed with [`Self::from_json`] or read from the server, and not modified
    /// since, it is the original text, unchanged. Otherwise it is a compact JSON object with
    /// the keys in the order of [`Self::as_map`]. In that object, each value that came from
    /// the original text and whose key was not replaced or removed since is written with its
    /// original text, unchanged down to its spacing, so integers too large for 64 bits keep
    /// their exact digits. The other values are written compactly from their [`Value`].
    #[must_use]
    pub fn to_json(&self) -> String {
        if let Some(text) = &self.text {
            return text.clone();
        }
        let mut json = String::from("{");
        for (key, value) in &self.map {
            if json.len() > 1 {
                json.push(',');
            }
            json.push_str(&Value::from(key.as_str()).to_string());
            json.push(':');
            match self.raw.get(key) {
                Some(raw) => json.push_str(raw.get()),
                None => json.push_str(&value.to_string()),
            }
        }
        json.push('}');
        json
    }

    pub(crate) fn to_wire(&self) -> Vec<u8> {
        self.to_json().into_bytes()
    }
}

impl TryFrom<Map<String, Value>> for UserMetadata {
    type Error = Error;

    fn try_from(map: Map<String, Value>) -> Result<Self> {
        check_keys(&map, "")?;
        Ok(Self {
            map,
            text: None,
            raw: BTreeMap::new(),
        })
    }
}

impl TryFrom<Value> for UserMetadata {
    type Error = Error;

    fn try_from(value: Value) -> Result<Self> {
        match value {
            Value::Object(map) => Self::try_from(map),
            other => Err(Error::invalid_argument(format!(
                "user metadata must be a JSON object, not {}",
                kind(&other)
            ))),
        }
    }
}

impl std::str::FromStr for UserMetadata {
    type Err = Error;

    fn from_str(text: &str) -> Result<Self> {
        Self::from_json(text)
    }
}

impl From<UserMetadata> for Map<String, Value> {
    fn from(metadata: UserMetadata) -> Self {
        metadata.map
    }
}

impl From<UserMetadata> for Value {
    fn from(metadata: UserMetadata) -> Self {
        Value::Object(metadata.map)
    }
}

fn valid_key(key: &str) -> bool {
    !key.is_empty()
        && !key.contains("--")
        && key
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b" _-".contains(&b))
}

fn check_keys(map: &Map<String, Value>, path: &str) -> Result<()> {
    if let Some(key) = map.keys().find(|k| !valid_key(k)) {
        return Err(invalid_key(&join(path, key)));
    }
    map.iter()
        .try_for_each(|(key, value)| check_value(value, &join(path, key)))
}

fn check_value(value: &Value, path: &str) -> Result<()> {
    match value {
        Value::Object(map) => check_keys(map, path),
        Value::Array(items) => items
            .iter()
            .enumerate()
            .try_for_each(|(i, item)| check_value(item, &format!("{path}[{i}]"))),
        _ => Ok(()),
    }
}

fn check_finite<T: Serialize + ?Sized>(value: &T, path: &str) -> Result<()> {
    match finite::non_finite(value, path) {
        Some(path) => Err(Error::invalid_argument(format!(
            "user metadata '{path}' is NaN or infinite, which JSON cannot hold"
        ))),
        None => Ok(()),
    }
}

fn join(path: &str, key: &str) -> String {
    if path.is_empty() {
        key.to_owned()
    } else {
        format!("{path}.{key}")
    }
}

fn invalid_key(path: &str) -> Error {
    Error::invalid_argument(format!(
        "invalid user metadata key '{path}': a key must be non-empty, have no '--' and use only ASCII letters, digits, spaces, '_' and '-'"
    ))
}

fn kind(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "a boolean",
        Value::Number(_) => "a number",
        Value::String(_) => "a string",
        Value::Array(_) => "an array",
        Value::Object(_) => "an object",
    }
}

type Parsed = std::result::Result<Option<UserMetadata>, String>;

#[derive(Debug, Default)]
pub(crate) struct StoredMetadata {
    json: Option<String>,
    parsed: OnceLock<Parsed>,
}

impl StoredMetadata {
    pub(crate) fn from_wire(bytes: Vec<u8>) -> std::result::Result<Self, FromUtf8Error> {
        let json = if bytes.is_empty() {
            None
        } else {
            Some(String::from_utf8(bytes)?)
        };
        Ok(Self {
            json,
            parsed: OnceLock::new(),
        })
    }

    pub(crate) fn json(&self) -> Option<&str> {
        self.json.as_deref()
    }

    pub(crate) fn get(&self, owner: impl FnOnce() -> String) -> Result<Option<&UserMetadata>> {
        self.parsed
            .get_or_init(|| self.json.as_deref().map_or(Ok(None), parse_stored))
            .as_ref()
            .map(Option::as_ref)
            .map_err(|msg| {
                Error::new(
                    ErrorKind::Protocol,
                    format!("{}: user metadata {msg}", owner()),
                )
            })
    }
}

fn parse_stored(text: &str) -> Parsed {
    match serde_json::from_str::<Value>(text) {
        Ok(Value::Object(map)) => Ok(Some(UserMetadata {
            map,
            text: Some(text.to_owned()),
            raw: BTreeMap::new(),
        })),
        Ok(Value::Null) => Ok(None),
        Ok(other) => Err(format!(
            "is {}, not a JSON object; user_metadata_json() returns it as stored",
            kind(&other)
        )),
        Err(e) => Err(format!("is not valid JSON: {e}")),
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Rig {
        rate: u32,
        name: String,
        gains: Vec<f64>,
    }

    fn refused(text: &str) -> Error {
        UserMetadata::from_json(text).unwrap_err()
    }

    #[test]
    fn big_integers_exact() {
        let text = r#"{"big": 1180591620717411303424, "neg": -1180591620717411303425}"#;
        let mut metadata = UserMetadata::from_json(text).unwrap();
        assert_eq!(metadata.to_wire(), text.as_bytes());
        assert_eq!(metadata.remove("absent"), None);
        assert_eq!(metadata.to_json(), text);
        metadata.insert("rate", 10).unwrap();
        assert_eq!(
            metadata.to_json(),
            r#"{"big":1180591620717411303424,"neg":-1180591620717411303425,"rate":10}"#
        );
        assert_eq!(metadata.to_wire(), metadata.to_json().as_bytes());
    }

    #[test]
    fn nested_big_integers_kept() {
        let pose = r#"{"id": 36893488147419103232, "ids": [18446744073709551616, -1]}"#;
        let text = format!(r#"{{"pose": {pose}, "b": 1}}"#);
        let mut metadata = UserMetadata::from_json(&text).unwrap();
        metadata.insert("b", 2).unwrap();
        assert_eq!(metadata.to_json(), format!(r#"{{"b":2,"pose":{pose}}}"#));
    }

    #[test]
    fn replaced_key_rewritten() {
        let text = r#"{"big": 1180591620717411303424, "k": 1}"#;
        let mut metadata = UserMetadata::from_json(text).unwrap();
        metadata.insert("k", "v").unwrap();
        assert_eq!(
            metadata.to_json(),
            r#"{"big":1180591620717411303424,"k":"v"}"#
        );
        metadata.insert("big", 5).unwrap();
        assert_eq!(metadata.to_json(), r#"{"big":5,"k":"v"}"#);
    }

    #[test]
    fn removed_key_dropped() {
        let text = r#"{"a": 1180591620717411303424, "b": 1, "c": [2]}"#;
        let mut metadata = UserMetadata::from_json(text).unwrap();
        assert_eq!(metadata.remove("b"), Some(json!(1)));
        assert_eq!(
            metadata.to_json(),
            r#"{"a":1180591620717411303424,"c":[2]}"#
        );
        metadata.remove("a");
        metadata.insert("a", 7).unwrap();
        assert_eq!(metadata.to_json(), r#"{"a":7,"c":[2]}"#);
    }

    #[test]
    fn failed_insert_keeps_text() {
        let text = r#"{"big": 1180591620717411303424}"#;
        let mut metadata = UserMetadata::from_json(text).unwrap();
        assert!(metadata.insert("bad key!", 1).is_err());
        assert_eq!(metadata.to_json(), text);
    }

    #[test]
    fn duplicate_keys_last_wins() {
        let text = r#"{"a": 1, "a": 1180591620717411303424}"#;
        let mut metadata = UserMetadata::from_json(text).unwrap();
        metadata.insert("b", 2).unwrap();
        assert_eq!(metadata.to_json(), r#"{"a":1180591620717411303424,"b":2}"#);
    }

    #[test]
    fn stored_keeps_big_integers() {
        let stored = StoredMetadata::from_wire(br#"{"big": 1180591620717411303424}"#.to_vec());
        let stored = stored.unwrap();
        let mut metadata = stored.get(|| "seq".to_owned()).unwrap().unwrap().clone();
        metadata.insert("rate", 10).unwrap();
        assert_eq!(
            metadata.to_json(),
            r#"{"big":1180591620717411303424,"rate":10}"#
        );
    }

    #[test]
    fn valid_keys_accepted() {
        for key in ["valid-key 123", " valid-key ", "a_b", "-", "A9"] {
            assert!(valid_key(key), "{key}");
        }
        let metadata = UserMetadata::from_json(r#"{"valid-key 123": {" valid-key ": 1}}"#);
        assert!(metadata.is_ok());
    }

    #[test]
    fn invalid_keys_refused() {
        for key in ["", "a--b", "a.b", "é", "a*", "a/b"] {
            assert!(!valid_key(key), "{key}");
            let error = UserMetadata::from_serialize(&json!({ key: 1 })).unwrap_err();
            assert_eq!(error.kind(), ErrorKind::InvalidArgument);
            assert!(error.to_string().contains(&format!("'{key}'")), "{error}");
        }
    }

    #[test]
    fn nested_key_refused() {
        let error = refused(r#"{"a": {"b": {"c.d": 1}}}"#);
        assert_eq!(error.kind(), ErrorKind::InvalidArgument);
        assert!(error.to_string().contains("'a.b.c.d'"), "{error}");
    }

    #[test]
    fn array_key_refused() {
        let error = refused(r#"{"x": [{"ok": 1}, {"a--b": 1}]}"#);
        assert_eq!(error.kind(), ErrorKind::InvalidArgument);
        assert!(error.to_string().contains("'x[1].a--b'"), "{error}");
        let error = refused(r#"{"x": [[{"a--b": 1}]]}"#);
        assert!(error.to_string().contains("'x[0][0].a--b'"), "{error}");
    }

    #[test]
    fn non_object_refused() {
        for text in ["[1, 2]", "1", "\"a\"", "null", "true"] {
            let error = refused(text);
            assert_eq!(error.kind(), ErrorKind::InvalidArgument);
            assert!(error.to_string().contains("JSON object"), "{error}");
        }
    }

    #[test]
    fn bad_json_refused() {
        let error = refused("{\"a\": ");
        assert_eq!(error.kind(), ErrorKind::InvalidArgument);
        assert!(error.to_string().contains("not valid JSON"), "{error}");
    }

    #[test]
    fn insert_checks_key() {
        let mut metadata = UserMetadata::new();
        assert_eq!(metadata.insert("rate", 100).unwrap(), None);
        assert_eq!(metadata.insert("rate", 200).unwrap(), Some(json!(100)));
        let error = metadata.insert("a.b", 1).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidArgument);
        let error = metadata.insert("nested", json!({"x--y": 1})).unwrap_err();
        assert!(error.to_string().contains("'nested.x--y'"), "{error}");
        assert_eq!(metadata.len(), 1);
        assert_eq!(metadata.get("rate"), Some(&json!(200)));
        assert_eq!(metadata.remove("rate"), Some(json!(200)));
        assert!(metadata.is_empty());
    }

    #[test]
    fn serde_checks_keys() {
        let ok: UserMetadata = serde_json::from_str(r#"{"a": {"b": 1}}"#).unwrap();
        assert_eq!(serde_json::to_string(&ok).unwrap(), r#"{"a":{"b":1}}"#);
        let bad = serde_json::from_str::<UserMetadata>(r#"{"a": {"b.c": 1}}"#).unwrap_err();
        assert!(bad.to_string().contains("'a.b.c'"), "{bad}");
    }

    #[test]
    fn typed_roundtrip() {
        let rig = Rig {
            rate: 1000,
            name: "imu".to_owned(),
            gains: vec![0.1, 2.5],
        };
        let metadata = UserMetadata::from_serialize(&rig).unwrap();
        assert_eq!(metadata.get("rate"), Some(&json!(1000)));
        assert_eq!(metadata.deserialize_as::<Rig>().unwrap(), rig);
        let reread = UserMetadata::from_json(&metadata.to_json()).unwrap();
        assert_eq!(reread, metadata);
    }

    #[derive(Serialize)]
    enum Mode {
        Gain(f64),
        Pair(u8, f32),
        Named { scale: f64 },
    }

    #[test]
    fn nan_refused() {
        let rig = Rig {
            rate: 1,
            name: "imu".to_owned(),
            gains: vec![0.5, f64::NAN],
        };
        let error = UserMetadata::from_serialize(&rig).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidArgument);
        assert!(error.to_string().contains("'gains[1]'"), "{error}");
        let nested = json!({"a": {"b": [1, {"c": 2}]}});
        assert!(UserMetadata::from_serialize(&nested).is_ok());
        let map = std::collections::BTreeMap::from([("k", [f32::NAN])]);
        let error = UserMetadata::from_serialize(&map).unwrap_err();
        assert!(error.to_string().contains("'k[0]'"), "{error}");
    }

    #[test]
    fn infinity_refused() {
        let mut metadata = UserMetadata::new();
        let error = metadata.insert("gain", f64::INFINITY).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidArgument);
        assert!(error.to_string().contains("'gain'"), "{error}");
        let error = metadata
            .insert("v", vec![Some(1.0), Some(f64::NEG_INFINITY)])
            .unwrap_err();
        assert!(error.to_string().contains("'v[1]'"), "{error}");
        assert_eq!(metadata.insert("none", None::<f64>).unwrap(), None);
        assert_eq!(metadata.get("none"), Some(&Value::Null));
        assert_eq!(metadata.len(), 1);
    }

    #[test]
    fn variant_paths() {
        let cases = [
            (Mode::Gain(f64::NAN), "'m.Gain'"),
            (Mode::Pair(1, f32::INFINITY), "'m.Pair[1]'"),
            (Mode::Named { scale: f64::NAN }, "'m.Named.scale'"),
        ];
        for (mode, path) in cases {
            let error = UserMetadata::new().insert("m", mode).unwrap_err();
            assert!(error.to_string().contains(path), "{error}");
        }
    }

    #[test]
    fn typed_mismatch_schema() {
        let metadata = UserMetadata::from_json(r#"{"rate": "fast"}"#).unwrap();
        let error = metadata.deserialize_as::<Rig>().unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Schema);
    }

    #[test]
    fn empty_sends_braces() {
        assert_eq!(UserMetadata::new().to_wire(), b"{}");
        assert_eq!(UserMetadata::default().to_json(), "{}");
    }

    #[test]
    fn stored_empty_none() {
        let stored = StoredMetadata::from_wire(Vec::new()).unwrap();
        assert_eq!(stored.json(), None);
        assert_eq!(stored.get(|| "seq".to_owned()).unwrap(), None);
    }

    #[test]
    fn stored_null_none() {
        let stored = StoredMetadata::from_wire(b"null".to_vec()).unwrap();
        assert_eq!(stored.json(), Some("null"));
        assert_eq!(stored.get(|| "seq".to_owned()).unwrap(), None);
    }

    #[test]
    fn stored_object_parsed() {
        let stored = StoredMetadata::from_wire(br#"{"a.b": [1]}"#.to_vec()).unwrap();
        let metadata = stored.get(|| "seq".to_owned()).unwrap().unwrap();
        assert_eq!(metadata.get("a.b"), Some(&json!([1])));
    }

    #[test]
    fn stored_array_kept() {
        let stored = StoredMetadata::from_wire(b"[1,2]".to_vec()).unwrap();
        let error = stored.get(|| "topic 'seq/a'".to_owned()).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Protocol);
        assert!(error.to_string().starts_with("topic 'seq/a': "), "{error}");
        assert!(error.to_string().contains("an array"), "{error}");
        assert_eq!(
            stored.get(|| "x".to_owned()).unwrap_err().kind(),
            ErrorKind::Protocol
        );
        assert_eq!(stored.json(), Some("[1,2]"));
    }

    #[test]
    fn stored_bad_json() {
        let stored = StoredMetadata::from_wire(b"{".to_vec()).unwrap();
        let error = stored.get(|| "seq".to_owned()).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Protocol);
        assert!(error.to_string().contains("not valid JSON"), "{error}");
    }

    #[test]
    fn stored_bad_utf8() {
        assert!(StoredMetadata::from_wire(vec![b'"', 0xff, b'"']).is_err());
    }
}
