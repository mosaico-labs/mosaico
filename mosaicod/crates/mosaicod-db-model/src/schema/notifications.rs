use std::str::FromStr;

use mosaicod_core::types;

use crate as db;

#[derive(Debug)]
pub struct SequenceNotificationRecord {
    pub sequence_notification_id: i32,
    pub sequence_id: i32,
    /// Unique identifier of the sequence notification.
    pub sequence_notification_uuid: uuid::Uuid,
    /// Stored string representation of the [`NotificationType`](types::NotificationType).
    pub notification_type: String,
    pub msg: Option<String>,
    /// Creation time, in nanoseconds since the Unix epoch.
    pub creation_unix_tstamp: i64,
}

impl SequenceNotificationRecord {
    pub fn into_notification(
        self,
        loc: types::SequenceLocator,
    ) -> types::Notification<types::SequenceLocator> {
        types::Notification {
            uuid: self.sequence_notification_uuid.into(),
            target: loc,
            notification_type: self.notification_type(),
            msg: self.msg,
            created_at: types::Timestamp::from(self.creation_unix_tstamp).into(),
        }
    }

    /// Returns the id of the persistent notification record.
    ///
    /// Returns **`None`** if this entity has not yet been persisted to the database.
    pub fn id(&self) -> Option<i32> {
        if self.sequence_notification_id == db::UNREGISTERED {
            None
        } else {
            Some(self.sequence_notification_id)
        }
    }

    pub fn notification_type(&self) -> types::NotificationType {
        // Here we use unwrap since we assume that if `SequenceNotification` is
        // constructed correctly there is always a conversion from str to `NotificationType`
        types::NotificationType::from_str(&self.notification_type).unwrap()
    }

    pub fn creation_timestamp(&self) -> types::Timestamp {
        types::Timestamp::from(self.creation_unix_tstamp)
    }

    pub fn uuid(&self) -> types::Uuid {
        self.sequence_notification_uuid.into()
    }
}

#[derive(Debug)]
pub struct TopicNotificationRecord {
    pub topic_notification_id: i32,
    pub topic_id: i32,
    /// Unique identifier of the topic notification.
    pub topic_notification_uuid: uuid::Uuid,
    /// Stored string representation of the [`NotificationType`](types::NotificationType).
    pub notification_type: String,
    pub msg: Option<String>,
    /// Creation time, in nanoseconds since the Unix epoch.
    pub creation_unix_tstamp: i64,
}

impl TopicNotificationRecord {
    pub fn into_notification(
        self,
        loc: types::TopicLocator,
    ) -> types::Notification<types::TopicLocator> {
        types::Notification {
            uuid: self.topic_notification_uuid.into(),
            target: loc,
            notification_type: self.notification_type(),
            msg: self.msg,
            created_at: types::Timestamp::from(self.creation_unix_tstamp).into(),
        }
    }

    /// Returns the notification id.
    ///
    /// Returns [`None`] if this entity has not yet been persisted to the database.
    pub fn id(&self) -> Option<i32> {
        if self.topic_notification_id == db::UNREGISTERED {
            None
        } else {
            Some(self.topic_notification_id)
        }
    }

    pub fn notification_type(&self) -> types::NotificationType {
        types::NotificationType::from_str(&self.notification_type).unwrap()
    }

    pub fn creation_timestamp(&self) -> types::Timestamp {
        types::Timestamp::from(self.creation_unix_tstamp)
    }

    pub fn uuid(&self) -> types::Uuid {
        self.topic_notification_uuid.into()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SEQUENCE_UUID: uuid::Uuid = uuid::Uuid::from_u128(42);
    const SEQUENCE_TIMESTAMP: i64 = 1_234_567_890;
    const SEQUENCE_MESSAGE: &str = "sequence failure";
    const TOPIC_UUID: uuid::Uuid = uuid::Uuid::from_u128(43);
    const TOPIC_TIMESTAMP: i64 = 9_876_543_210;

    fn sequence_notification(id: i32) -> SequenceNotificationRecord {
        SequenceNotificationRecord {
            sequence_notification_id: id,
            sequence_id: 1,
            sequence_notification_uuid: SEQUENCE_UUID,
            notification_type: "error".to_owned(),
            msg: Some(SEQUENCE_MESSAGE.to_owned()),
            creation_unix_tstamp: SEQUENCE_TIMESTAMP,
        }
    }

    fn topic_notification(id: i32) -> TopicNotificationRecord {
        TopicNotificationRecord {
            topic_notification_id: id,
            topic_id: 2,
            topic_notification_uuid: TOPIC_UUID,
            notification_type: "error".to_owned(),
            msg: None,
            creation_unix_tstamp: TOPIC_TIMESTAMP,
        }
    }

    fn assert_notification<L>(
        notification: types::Notification<L>,
        uuid: uuid::Uuid,
        locator: L,
        msg: Option<&str>,
        created_at: &str,
    ) where
        L: types::Locator + PartialEq + std::fmt::Debug,
    {
        assert_eq!(notification.uuid.as_ref(), &uuid);
        assert_eq!(notification.target, locator);
        assert_eq!(notification.notification_type.to_string(), "error");
        assert_eq!(notification.msg.as_deref(), msg);
        assert_eq!(notification.created_at.fmt_to_ms(), created_at);
    }

    #[test]
    fn notification_ids_distinguish_unregistered_records() {
        for (id, expected) in [
            (db::UNREGISTERED, None),
            (-2, Some(-2)),
            (0, Some(0)),
            (17, Some(17)),
        ] {
            assert_eq!(sequence_notification(id).id(), expected);
            assert_eq!(topic_notification(id).id(), expected);
        }
    }

    #[test]
    fn sequence_notification_preserves_stored_values() {
        let record = sequence_notification(17);
        assert_eq!(record.uuid().as_ref(), &SEQUENCE_UUID);
        assert_eq!(record.creation_timestamp().as_i64(), SEQUENCE_TIMESTAMP);
        assert_eq!(record.notification_type().to_string(), "error");

        let locator: types::SequenceLocator = "sequence".parse().unwrap();
        assert_notification(
            record.into_notification(locator.clone()),
            SEQUENCE_UUID,
            locator,
            Some(SEQUENCE_MESSAGE),
            "19700101000001234",
        );
    }

    #[test]
    fn topic_notification_preserves_stored_values() {
        let record = topic_notification(17);
        assert_eq!(record.uuid().as_ref(), &TOPIC_UUID);
        assert_eq!(record.creation_timestamp().as_i64(), TOPIC_TIMESTAMP);
        assert_eq!(record.notification_type().to_string(), "error");

        let locator: types::TopicLocator = "sequence/topic".parse().unwrap();
        assert_notification(
            record.into_notification(locator.clone()),
            TOPIC_UUID,
            locator,
            None,
            "19700101000009876",
        );
    }

    #[test]
    #[should_panic(expected = "unknown notification type `invalid-sequence-type`")]
    fn unknown_sequence_notification_type_panics() {
        let record = SequenceNotificationRecord {
            notification_type: "invalid-sequence-type".to_owned(),
            ..sequence_notification(17)
        };
        record.into_notification("sequence".parse().unwrap());
    }

    #[test]
    #[should_panic(expected = "unknown notification type `invalid-topic-type`")]
    fn unknown_topic_notification_type_panics() {
        let record = TopicNotificationRecord {
            notification_type: "invalid-topic-type".to_owned(),
            ..topic_notification(17)
        };
        record.into_notification("sequence/topic".parse().unwrap());
    }
}
