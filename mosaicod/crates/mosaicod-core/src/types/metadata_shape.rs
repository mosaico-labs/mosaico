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
    /// The hash covers one line for each path and type: the path, a tab, the type name in
    /// lower case and a newline. The lines are sorted by the bytes of the path and then by
    /// the bytes of the type name, and the first 8 bytes of their SHA-256 are read as a
    /// big-endian signed integer.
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
