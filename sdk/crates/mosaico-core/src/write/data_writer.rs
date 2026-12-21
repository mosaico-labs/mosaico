//! The writer of a topic that takes values of one type, the counterpart of the typed streamer of
//! the reads.

use std::marker::PhantomData;

use crate::error::Result;
use crate::ontology::Encode;
use crate::time::Timestamp;
use crate::write::topic::TopicWriter;

/// Writes values of the type `T` to one topic during a write session.
///
/// [`crate::SequenceWriter::topic_create_for`] returns one for the topic it creates, and
/// [`TopicWriter::typed`] makes one for a topic found by name. It is a handle to the topic, as
/// the [`TopicWriter`] inside it is: its clones write the same topic, and dropping one changes
/// nothing.
///
/// [`Self::push`] adds a value. Everything else is on the [`TopicWriter`] that
/// [`Self::topic_writer`] returns: finalizing the topic, applying its error policy, reading its
/// status or pushing Arrow batches. Its documentation tells how the values are sent.
pub struct TopicDataWriter<T: Encode> {
    topic: TopicWriter,
    values: PhantomData<fn(&T)>,
}

impl<T: Encode> Clone for TopicDataWriter<T> {
    fn clone(&self) -> Self {
        Self::new(self.topic.clone())
    }
}

impl<T: Encode> std::fmt::Debug for TopicDataWriter<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TopicDataWriter")
            .field("ontology_tag", &T::TAG)
            .field("topic", &self.topic)
            .finish()
    }
}

impl<T: Encode> TopicDataWriter<T> {
    pub(super) fn new(topic: TopicWriter) -> Self {
        Self {
            topic,
            values: PhantomData,
        }
    }

    /// Adds one value to the topic, with the timestamp `timestamp_ns` in nanoseconds.
    ///
    /// The value is checked with [`Encode::check`] and appended to the writer's buffer, which is
    /// sent as described on [`TopicWriter`]. The call may wait for room in the topic's queue.
    ///
    /// # Errors
    ///
    /// Besides the errors common to the calls of the writer (see [`TopicWriter`]):
    /// - [`crate::ErrorKind::InvalidArgument`] if `timestamp_ns` is lower than the last
    ///   timestamp pushed, or if the value alone is larger than
    ///   [`crate::ServerInfo::max_batch_size_bytes`], in which case it is dropped;
    /// - [`crate::ErrorKind::Schema`] if the builder of `T` does not return the columns of
    ///   [`Encode::fields`], see [`crate::RecordBuilder::finish`];
    /// - the error of [`Encode::check`], if it refuses the value.
    pub async fn push(&self, timestamp_ns: impl Into<Timestamp>, value: &T) -> Result<()> {
        self.topic.push(timestamp_ns, value).await
    }

    /// Returns the writer of the same topic that is not bound to a type.
    #[must_use]
    pub fn topic_writer(&self) -> &TopicWriter {
        &self.topic
    }
}
