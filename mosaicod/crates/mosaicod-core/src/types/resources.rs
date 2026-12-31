use std::cmp::PartialEq;
use std::ops::Deref;
use std::path;
use std::str::FromStr;

use super::{Format, SessionMetadata, TimestampRange};
use crate::{Error, constants, traits, types};

// ////////////////////////////////////////////////////////////////////////////
// RESOURCE LOCATOR
// ////////////////////////////////////////////////////////////////////////////

/// Enumerates the types of resources available in Mosaico.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ResourceKind {
    /// A resource that represents a collection of sessions and topics.
    Sequence,
    /// A resource that represents a group of topics uploaded together.
    Session,
    /// A resource that represents a stream of data.
    Topic,
}

impl std::fmt::Display for ResourceKind {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        let kind = match self {
            ResourceKind::Sequence => "Sequence",
            ResourceKind::Session => "Session",
            ResourceKind::Topic => "Topic",
        };
        write!(f, "{kind}")
    }
}

pub trait Locator: std::fmt::Display {
    fn kind() -> ResourceKind;
}

/// Returns whether `name` is a valid name of a sequence, a session or a topic:
/// it begins with an ASCII letter or digit and holds only ASCII letters,
/// digits, `-` and `_`, and also `/` when `nested`.
fn is_valid_name(name: &str, nested: bool) -> bool {
    name.starts_with(|c: char| c.is_ascii_alphanumeric())
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_' || (nested && c == '/'))
}

// ////////////////////////////////////////////////////////////////////////////
// TOPIC
// ////////////////////////////////////////////////////////////////////////////

pub const TOPIC_FOLDER_PREFIX: &str = "tp_";

/// Uniquely identifies a topic resource and an optional time-based filter.
#[derive(Debug, Clone)]
pub struct TopicLocator {
    /// The unique string identifier for the sequence (e.g., `my_sequence`).
    pub sequence: SequenceLocator,

    /// Topic name (it does not contain the sequence nor the '/' separator, e.g. my/topic).
    name: String,
}

impl Locator for TopicLocator {
    fn kind() -> ResourceKind {
        ResourceKind::Topic
    }
}

/// Checks whether the given string is a valid topic part or not.
fn is_invalid_topic(topic: &str) -> bool {
    !is_valid_name(topic, true) || topic.ends_with('/') || topic.contains("//")
}

impl FromStr for TopicLocator {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self, Error> {
        let (sequence_part, topic_part) = s
            .split_once('/')
            .ok_or_else(|| Error::bad_locator(s.to_owned()))?;

        let sequence = SequenceLocator::from_str(sequence_part)?;

        if is_invalid_topic(topic_part) {
            return Err(Error::bad_locator(s.to_owned()));
        }

        Ok(Self {
            sequence,
            name: topic_part.to_owned(),
        })
    }
}

impl PartialEq for TopicLocator {
    fn eq(&self, other: &Self) -> bool {
        self.sequence == other.sequence && self.name == other.name
    }
}

impl Eq for TopicLocator {}

impl PartialOrd for TopicLocator {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for TopicLocator {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.sequence
            .cmp(&other.sequence)
            .then_with(|| self.name.cmp(&other.name))
    }
}

impl std::fmt::Display for TopicLocator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}/{}", self.sequence, self.name)
    }
}

/// Path inside object store of the topic's root folder.
#[derive(Debug, Clone)]
pub struct TopicPathInStore(String);

impl TopicPathInStore {
    fn generate_random_folder_name() -> String {
        let id = ulid::Ulid::generate();
        format!("{TOPIC_FOLDER_PREFIX}{id}")
    }

    #[allow(clippy::new_without_default)]
    #[must_use]
    pub fn new() -> Self {
        Self(Self::generate_random_folder_name())
    }

    #[must_use]
    pub fn root(&self) -> &path::Path {
        path::Path::new(&self.0)
    }

    /// Returns the filename of the data file.
    ///
    /// The data file is composed as follows:
    /// ```txt,ignore
    /// [chunk_number].[extension]
    /// ```
    pub fn data_file(chunk_number: usize, extension: &dyn traits::AsExtension) -> String {
        format!("{chunk_number:05}.{ext}", ext = extension.as_extension())
    }

    /// Returns the complete path of a specific data file.
    ///
    /// # Example
    /// ```txt, ignore
    /// sequence/my/topic/data/0000.parquet
    /// ```
    pub fn path_data(
        &self,
        chunk_number: usize,
        extension: &dyn traits::AsExtension,
    ) -> path::PathBuf {
        let filename = Self::data_file(chunk_number, extension);
        self.data_folder_path().join(filename)
    }

    /// Return the complete path of the folder containing all data
    ///
    /// # Example
    /// ```txt, ignore
    /// sequence/my/topic/data
    /// ```
    #[must_use]
    pub fn data_folder_path(&self) -> path::PathBuf {
        self.root().join("data")
    }

    /// Return the full path of the metadata file.
    #[must_use]
    pub fn path_metadata(&self) -> path::PathBuf {
        self.root().join("metadata.json")
    }
}

impl From<String> for TopicPathInStore {
    /// WARNING: No checks performed on the input string.
    fn from(s: String) -> Self {
        Self(s)
    }
}

impl From<TopicPathInStore> for String {
    fn from(s: TopicPathInStore) -> Self {
        s.0
    }
}

impl std::fmt::Display for TopicPathInStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Properties of a topic, set when it is created, except `completed_at`.
#[derive(Debug, Clone)]
pub struct TopicProperties {
    pub locator: TopicLocator,
    pub session_locator: types::SessionLocator,
    pub created_at: types::Timestamp,
    /// Set when the topic data upload is finalized.
    pub completed_at: Option<types::Timestamp>,
    /// Tag of the ontology the topic data follows.
    pub ontology_tag: String,
    /// Format used to serialize the topic data.
    pub serialization_format: Format,
}

/// Aggregated statistics for a topic's chunks.
#[derive(Debug, Clone, Default)]
pub struct TopicChunksStats {
    pub chunks_count: u64,
    pub total_size_bytes: u64,
    pub total_row_count: u64,
    /// Average row footprint in uncompressed Arrow bytes.
    pub avg_bytes_per_row: u64,
}

/// Represents system-level metadata and statistical information for a specific topic.
///
/// This struct provides a snapshot of the topic's physical state on disk, including
/// its size, structure, and lifecycle status.
#[derive(Debug, Clone)]
pub struct TopicDataInfo {
    /// Number of chunks considering the whole topic.
    pub total_chunks: u64,
    /// Total size in bytes of the data.
    /// Metadata and other system files are excluded in the count.
    pub total_bytes: u64,
    /// First and last timestamps present in the topic data.
    /// `None` if the topic has no data, or it's not yet finalized.
    pub timestamp_range: Option<TimestampRange>,
    /// Total number of samples for the topic.
    pub total_row_count: u64,
}

/// Statistics of the topic data within a time window, or within the whole topic when no
/// window is given.
#[derive(Debug, Clone)]
pub struct TopicTimeWindowInfo {
    /// First and last timestamps observed in the topic data within the window.
    /// `None` if the topic has no data in the window.
    pub timestamp_range: Option<TimestampRange>,
    /// Number of samples within the window.
    pub row_count: u64,
}

/// Information required to read topic data within a time window: encoding format and window statistics.
#[derive(Debug, Clone)]
pub struct TopicReadInfo {
    pub locator: TopicLocator,
    /// Tag of the ontology the topic data follows.
    pub ontology_tag: String,
    /// Format used to serialize the topic data.
    pub serialization_format: Format,
    /// Statistics of the topic data within the time window.
    pub time_window: TopicTimeWindowInfo,
}

/// Description of a topic: its properties and its data statistics.
///
/// It holds no user metadata, which is read separately.
#[derive(Debug, Clone)]
pub struct TopicInfo {
    pub properties: TopicProperties,
    pub data_info: TopicDataInfo,
}

// ////////////////////////////////////////////////////////////////////////////
// SESSION
// ////////////////////////////////////////////////////////////////////////////

/// Uniquely identifies a session resource.
///
/// A session is a collection of topics uploaded together.
/// The accepted locator format is `my_sequence:<session>`,
/// where `<session>` is a ULID generated by the server (e.g. `my_sequence:<session-ULID>`).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SessionLocator {
    /// Parent sequence locator.
    pub sequence: SequenceLocator,
    /// Name of the session (it does not contain the sequence prefix, but only the session ULID).
    name: String,
}

impl SessionLocator {
    /// Creates a new session locator for the given parent sequence.
    #[must_use]
    pub fn new(parent: SequenceLocator) -> Self {
        Self {
            name: ulid::Ulid::generate().to_string(),
            sequence: parent,
        }
    }
}

impl Locator for SessionLocator {
    fn kind() -> ResourceKind {
        ResourceKind::Session
    }
}

impl FromStr for SessionLocator {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self, Error> {
        let mut split = s.split(':');

        let (Some(sequence_part), Some(session_part), None) =
            (split.next(), split.next(), split.next())
        else {
            return Err(Error::bad_locator(s.to_owned()));
        };

        let sequence = SequenceLocator::from_str(sequence_part)?;

        if !is_valid_name(session_part, false) {
            return Err(Error::bad_locator(s.to_owned()));
        }

        Ok(Self {
            sequence,
            name: session_part.to_owned(),
        })
    }
}

impl std::fmt::Display for SessionLocator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}:{}", self.sequence, self.name)
    }
}

// ////////////////////////////////////////////////////////////////////////////
// SEQUENCE
// ////////////////////////////////////////////////////////////////////////////

pub const SEQUENCE_FOLDER_PREFIX: &str = "sq_";

/// Uniquely identifies a sequence resource.
///
/// A sequence acts as a container for a collection of related topics. This locator
/// wraps a string (e.g., `my_sequence`) that provides a human-readable and stable identifier for the sequence.
/// No '/' chars are accepted in this string.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SequenceLocator {
    /// The unique string identifier for the sequence (e.g., `my_sequence`).
    name: String,
}

impl Locator for SequenceLocator {
    fn kind() -> ResourceKind {
        ResourceKind::Sequence
    }
}

impl Deref for SequenceLocator {
    type Target = String;

    fn deref(&self) -> &Self::Target {
        &self.name
    }
}

impl FromStr for SequenceLocator {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self, Error> {
        if !is_valid_name(s, false) {
            return Err(Error::bad_locator(s.to_owned()));
        }

        Ok(Self { name: s.to_owned() })
    }
}

impl From<SequenceLocator> for String {
    fn from(locator: SequenceLocator) -> Self {
        locator.name
    }
}

impl PartialEq<&str> for SequenceLocator {
    fn eq(&self, other: &&str) -> bool {
        self.name == *other
    }
}

impl PartialEq<SequenceLocator> for &str {
    fn eq(&self, other: &SequenceLocator) -> bool {
        self == &other.name
    }
}

impl std::fmt::Display for SequenceLocator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.name)
    }
}

/// Path inside object store of the sequence's root folder.
#[derive(Debug, Clone)]
pub struct SequencePathInStore(String);

impl SequencePathInStore {
    #[allow(clippy::new_without_default)]
    #[must_use]
    pub fn new() -> Self {
        Self(Self::generate_random_folder_name())
    }

    #[must_use]
    pub fn root(&self) -> &path::Path {
        path::Path::new(&self.0)
    }

    /// Returns the location of the metadata file associated with the sequence.
    ///
    /// The metadata file may or may not exist, no check performed by this function.
    #[must_use]
    pub fn path_metadata(&self) -> path::PathBuf {
        let mut path = self.root().join("metadata");
        path.set_extension(constants::ext::JSON);
        path
    }

    fn generate_random_folder_name() -> String {
        let id = ulid::Ulid::generate();
        format!("{SEQUENCE_FOLDER_PREFIX}{id}")
    }
}

impl From<String> for SequencePathInStore {
    /// WARNING: No checks performed on the input string.
    fn from(s: String) -> Self {
        Self(s)
    }
}

impl From<SequencePathInStore> for String {
    fn from(s: SequencePathInStore) -> Self {
        s.0
    }
}

impl std::fmt::Display for SequencePathInStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Description of a sequence: its creation time and its sessions.
///
/// It holds no user metadata, which is read separately.
pub struct SequenceInfo {
    pub locator: SequenceLocator,
    /// Timestamp of the sequence creation.
    pub created_at: super::Timestamp,
    pub sessions: Vec<SessionMetadata>,
}

// ////////////////////////////////////////////////////////////////////////////
// SEQUENCE TOPIC GROUP
// ////////////////////////////////////////////////////////////////////////////

/// Groups a specific sequence with its associated topics and an optional time filter.
#[derive(Debug)]
pub struct SequenceTopicGroup {
    pub sequence: SequenceLocator,
    // Vector of pairs containing topic locator (TopicLocator) and ontology tag (String).
    pub topics: Vec<(TopicLocator, String)>,
}

impl SequenceTopicGroup {
    #[must_use]
    pub fn new(sequence: SequenceLocator, topics: Vec<(TopicLocator, String)>) -> Self {
        Self { sequence, topics }
    }

    #[must_use]
    pub fn into_parts(self) -> (SequenceLocator, Vec<(TopicLocator, String)>) {
        (self.sequence, self.topics)
    }
}

/// A collection of [`SequenceTopicGroup`] items, providing utilities for
/// set-based operations like merging and intersection.
///
/// This wrapper facilitates grouped management of topics associated with specific
/// sequences, ensuring data consistency during complex merge operations.
#[derive(Debug)]
pub struct SequenceTopicGroupSet(Vec<SequenceTopicGroup>);

impl SequenceTopicGroupSet {
    #[must_use]
    pub fn new(groups: Vec<SequenceTopicGroup>) -> Self {
        Self(groups)
    }

    /// Returns and empty group set.
    #[must_use]
    pub fn empty() -> Self {
        Self(Vec::new())
    }

    /// Merges two sets of groups by intersecting sequences and joining their topics.
    ///
    /// Only groups present in both `self` and `groups` are retained. Topics within
    /// matched groups are combined, deduplicated, and sorted by name.
    /// # Example
    ///
    /// ```
    /// # use mosaicod_core::types::{SequenceTopicGroupSet, SequenceTopicGroup};
    /// # // Assuming SequenceTopicGroup and relevant types are in scope
    /// let set_a = SequenceTopicGroupSet::new(vec![/* ... */]);
    /// let set_b = SequenceTopicGroupSet::new(vec![/* ... */]);
    ///
    /// let merged = set_a.merge(set_b);
    /// ```
    #[must_use]
    pub fn merge(self, mut groups: Self) -> Self {
        let max_capacity = groups.0.len().max(self.0.len());
        let mut result = Vec::with_capacity(max_capacity);

        groups
            .0
            .sort_unstable_by(|a, b| a.sequence.cmp(&b.sequence));

        for mut self_grp in self.0 {
            let found = groups
                .0
                .binary_search_by(|grp_aux| grp_aux.sequence.cmp(&self_grp.sequence));

            if let Ok(found) = found {
                self_grp.topics.extend(groups.0[found].topics.clone());

                // Sort and remove duplicates
                self_grp.topics.sort_unstable();
                self_grp.topics.dedup_by(|a, b| a == b);

                result.push(self_grp);
            }
        }

        Self(result)
    }
}

impl Default for SequenceTopicGroupSet {
    fn default() -> Self {
        Self::empty()
    }
}

impl From<Vec<SequenceTopicGroup>> for SequenceTopicGroupSet {
    fn from(value: Vec<SequenceTopicGroup>) -> Self {
        Self::new(value)
    }
}

impl From<SequenceTopicGroupSet> for Vec<SequenceTopicGroup> {
    fn from(value: SequenceTopicGroupSet) -> Self {
        value.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_is_valid_name() {
        for name in ["name", "Name_1", "1-name", "a"] {
            assert!(is_valid_name(name, false), "{name}");
        }
        assert!(is_valid_name("my/nested-name_1", true));

        for name in [
            "", "_name", "-name", "/name", "na.me", "na me", "èname", "namè",
        ] {
            assert!(!is_valid_name(name, false), "{name}");
        }
        // The characters with a special meaning in a pattern.
        for c in [
            '*', '?', '#', '[', ']', '^', '~', '\\', '!', '&', '$', '%', ':', '\n',
        ] {
            assert!(!is_valid_name(&format!("na{c}me"), true), "{c:?}");
        }
        assert!(!is_valid_name("my/name", false));
    }

    #[test]
    fn test_merge_sequence_topic_groups() {
        let groups1 = SequenceTopicGroupSet::new(vec![
            SequenceTopicGroup::new(
                SequenceLocator::from_str("sequence_1").unwrap(),
                vec![
                    (
                        TopicLocator::from_str("sequence_1/topic_1").unwrap(),
                        "dummy_ontology".to_owned(),
                    ),
                    (
                        TopicLocator::from_str("sequence_1/topic_2").unwrap(),
                        "dummy_ontology".to_owned(),
                    ),
                ],
            ),
            SequenceTopicGroup::new(
                SequenceLocator::from_str("sequence_2").unwrap(),
                vec![(
                    TopicLocator::from_str("sequence_2/topic_1").unwrap(),
                    "dummy_ontology".to_owned(),
                )],
            ),
        ]);

        let groups2 = SequenceTopicGroupSet::new(vec![
            SequenceTopicGroup::new(
                SequenceLocator::from_str("sequence_1").unwrap(),
                vec![
                    (
                        TopicLocator::from_str("sequence_1/topic_1").unwrap(),
                        "dummy_ontology".to_owned(),
                    ),
                    (
                        TopicLocator::from_str("sequence_1/topic_3").unwrap(),
                        "dummy_ontology".to_owned(),
                    ),
                ],
            ),
            SequenceTopicGroup::new(
                SequenceLocator::from_str("sequence_3").unwrap(),
                vec![(
                    TopicLocator::from_str("sequence_3/topic_1").unwrap(),
                    "dummy_ontology".to_owned(),
                )],
            ),
        ]);

        let merged: Vec<SequenceTopicGroup> = groups1.merge(groups2).into();

        dbg!(&merged);

        assert_eq!(merged.len(), 1);
        assert_eq!(merged[0].sequence, "sequence_1");
        assert_eq!(merged[0].topics.len(), 3);
    }

    #[test]
    fn test_sequence_locator() {
        assert!("".parse::<SequenceLocator>().is_err());
        assert!("/my/wrong/sequence".parse::<SequenceLocator>().is_err());
        assert!("/my_wrong_sequence".parse::<SequenceLocator>().is_err());
        assert!("my_wrong/sequence".parse::<SequenceLocator>().is_err());
        assert!(" /my_wrong_sequence".parse::<SequenceLocator>().is_err());
        assert!("my_wrong_sequence ".parse::<SequenceLocator>().is_err());
        assert!("my wrong_sequence".parse::<SequenceLocator>().is_err());
        assert!("my wrong sequence".parse::<SequenceLocator>().is_err());
        assert!("/ wrong/sequence".parse::<SequenceLocator>().is_err());
        assert!(
            "/another:wrong_sequence"
                .parse::<SequenceLocator>()
                .is_err()
        );
        assert!("another:wrong_sequence".parse::<SequenceLocator>().is_err());
        assert!("_wrong_sequence".parse::<SequenceLocator>().is_err());
        assert!("wrong#sequence".parse::<SequenceLocator>().is_err());
        assert!("wrong?sequence".parse::<SequenceLocator>().is_err());

        let loc = "my_sequence".parse::<SequenceLocator>().unwrap();
        assert_eq!(loc, "my_sequence");

        for name in ["1sequence", "my-sequence", "My_Sequence-2"] {
            assert!(name.parse::<SequenceLocator>().is_ok(), "{name}");
        }
    }

    #[test]
    fn test_session_locator() {
        assert!(":wrong_session".parse::<SessionLocator>().is_err());
        assert!("/wrong_session".parse::<SessionLocator>().is_err());
        assert!("/sequence:wrong session".parse::<SessionLocator>().is_err());
        assert!("/sequence:wrong_session".parse::<SessionLocator>().is_err());
        assert!("sequence:wrong/session".parse::<SessionLocator>().is_err());
        assert!("sequence:wrong:session".parse::<SessionLocator>().is_err());
        assert!("sequence:wrong/session".parse::<SessionLocator>().is_err());
        assert!("sequence:wrong_session:".parse::<SessionLocator>().is_err());
        assert!("sequence:wrong#session".parse::<SessionLocator>().is_err());
        assert!(
            "  sequence:wrong_session  "
                .parse::<SessionLocator>()
                .is_err()
        );

        let loc = "my_sequence:my_session".parse::<SessionLocator>().unwrap();
        assert_eq!(loc.to_string(), "my_sequence:my_session");
    }

    #[test]
    fn test_generated_session_locator_parses_back() {
        let sequence = "my_sequence".parse::<SequenceLocator>().unwrap();
        let loc = SessionLocator::new(sequence);
        let parsed = loc.to_string().parse::<SessionLocator>().unwrap();
        assert_eq!(parsed.to_string(), loc.to_string());
    }

    #[test]
    fn test_topic_locator() {
        assert!("/wrong_topic".parse::<TopicLocator>().is_err());
        assert!("/wrong topic".parse::<TopicLocator>().is_err());
        assert!("sequence/ wrong topic".parse::<TopicLocator>().is_err());
        assert!("sequence/ wrong/topic".parse::<TopicLocator>().is_err());
        assert!("sequence/wrong topic".parse::<TopicLocator>().is_err());
        assert!("sequence/wrong/ topic".parse::<TopicLocator>().is_err());
        assert!("sequence/wrong / topic".parse::<TopicLocator>().is_err());
        assert!("sequence/wrong /topic".parse::<TopicLocator>().is_err());
        assert!("/another:wrong_topic".parse::<TopicLocator>().is_err());
        assert!("yet_another/wrong_topic/".parse::<TopicLocator>().is_err());
        assert!("yet_another/wrong/topic/".parse::<TopicLocator>().is_err());
        assert!("/my_sequence/my_topic".parse::<TopicLocator>().is_err());
        assert!(" my_sequence/my_topic ".parse::<TopicLocator>().is_err());
        assert!("my_sequence//my_topic".parse::<TopicLocator>().is_err());
        assert!("my_sequence/_my_topic".parse::<TopicLocator>().is_err());
        assert!("my_sequence/my[topic]".parse::<TopicLocator>().is_err());
        assert!("my_sequence/my_topic?".parse::<TopicLocator>().is_err());
        assert!(
            "my_sequence/my_topic//subtopic"
                .parse::<TopicLocator>()
                .is_err()
        );

        let loc = "my_sequence/my_topic".parse::<TopicLocator>().unwrap();
        assert_eq!(loc.to_string(), "my_sequence/my_topic");

        let loc = "my_sequence/my_topic/my_subtopic"
            .parse::<TopicLocator>()
            .unwrap();
        assert_eq!(loc.to_string(), "my_sequence/my_topic/my_subtopic");

        // Only the first character of the topic name must be a letter or a digit.
        for name in [
            "my_sequence/1topic",
            "my_sequence/my-topic/_raw",
            "my_sequence/cam/-x",
        ] {
            assert!(name.parse::<TopicLocator>().is_ok(), "{name}");
        }
    }

    #[test]
    fn test_sequence_path_in_store() {
        let rand_dir = SequencePathInStore::generate_random_folder_name();
        assert_eq!(rand_dir.len(), 29);
        assert!(rand_dir.starts_with("sq_"));

        let pis = SequencePathInStore::new();
        assert!(!pis.root().has_root());
        let metadata = pis.path_metadata();
        assert!(metadata.starts_with(pis.root()));
        assert_eq!(metadata.extension().unwrap(), constants::ext::JSON);
        assert!(metadata.ends_with("metadata.json"));
    }

    #[test]
    fn test_topic_path_in_store() {
        let rand_dir = TopicPathInStore::generate_random_folder_name();
        assert_eq!(rand_dir.len(), 29);
        assert!(rand_dir.starts_with("tp_"));

        let pis = TopicPathInStore::new();
        assert!(!pis.root().has_root());
        let metadata = pis.path_metadata();
        assert!(metadata.starts_with(pis.root()));
        assert_eq!(metadata.extension().unwrap(), constants::ext::JSON);
        assert!(metadata.ends_with("metadata.json"));

        let data_folder = pis.data_folder_path();
        assert!(&data_folder.starts_with(pis.root()));
        assert!(&data_folder.ends_with("data"));
    }
}
