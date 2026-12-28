use std::collections::BTreeSet;

use sha2::{Digest, Sha256};

/// Type of a node of a metadata document. A [`MetadataShape`] lists the types of the same path
/// in the order of these variants, while its hash sorts them by name.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum MetadataType {
    Null,
    Boolean,
    Integer,
    Float,
    String,
    Object,
    Array,
}

impl MetadataType {
    fn name(self) -> &'static str {
        match self {
            Self::Null => "null",
            Self::Boolean => "boolean",
            Self::Integer => "integer",
            Self::Float => "float",
            Self::String => "string",
            Self::Object => "object",
            Self::Array => "array",
        }
    }
}

/// The set of paths and types of a metadata document, without the values.
#[derive(Debug, Default, PartialEq)]
pub struct MetadataShape(BTreeSet<(String, MetadataType)>);

impl MetadataShape {
    pub fn insert(&mut self, path: String, kind: MetadataType) {
        self.0.insert((path, kind));
    }

    /// Returns the hash that identifies this shape in the database.
    ///
    /// The database migration computed the same hash for the rows that already existed, so
    /// this algorithm must not change unless the stored hashes are computed again.
    pub fn hash(&self) -> i64 {
        let mut lines: Vec<(&str, &str)> = self
            .0
            .iter()
            .map(|(path, kind)| (path.as_str(), kind.name()))
            .collect();
        lines.sort_unstable();

        let mut hasher = Sha256::new();
        for (path, kind) in lines {
            hasher.update(path);
            hasher.update("\t");
            hasher.update(kind);
            hasher.update("\n");
        }

        let mut first = [0; 8];
        first.copy_from_slice(&hasher.finalize()[..8]);
        i64::from_be_bytes(first)
    }
}

impl IntoIterator for MetadataShape {
    type Item = (String, MetadataType);
    type IntoIter = std::collections::btree_set::IntoIter<Self::Item>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}

/// The kind of resource whose user metadata is described.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MetadataScope {
    Sequence,
    Topic,
}

/// A key of the user metadata, with its type and the number of resources that have it.
#[derive(Debug, PartialEq)]
pub struct MetadataField {
    /// The path of the key, as written in a query filter.
    pub path: String,
    pub kind: MetadataType,
    pub count: u64,
}

/// The keys of the user metadata of a set of resources.
#[derive(Debug, PartialEq)]
pub struct MetadataSchema {
    pub fields: Vec<MetadataField>,
    /// True when some keys may be missing from `fields` and some counts may be too low.
    pub incomplete: bool,
}
