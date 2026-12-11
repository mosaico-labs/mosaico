use std::ops::Deref;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::Error;

/// Sentinel value to represent the positive unbounded timestamp.
const TIMESTAMP_UB_POS_SENTINEL: i64 = i64::MAX;
/// Sentinel value to represent the negative unbounded timestamp.
const TIMESTAMP_UB_NEG_SENTINEL: i64 = i64::MIN;

/// Timestamp format used by mosaico, currently this timestamp represent nanoseconds
/// units of time (stored as 64bit integer).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default)]
pub struct Timestamp(i64);

impl Timestamp {
    /// Returns the current system time as a nanosecond-precision UTC timestamp.
    ///
    /// # Panics
    ///
    /// This function will panic if the system clock is set to a time prior to the
    /// Unix Epoch (January 1, 1970).
    pub fn now() -> Self {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect(
                "unable to retrieve system time from unix epoch, the Beatles are still together?",
            )
            .as_nanos() as i64;
        Self(now)
    }

    pub fn is_unbounded_pos(&self) -> bool {
        self.0 == TIMESTAMP_UB_POS_SENTINEL
    }

    pub fn is_unbounded_neg(&self) -> bool {
        self.0 == TIMESTAMP_UB_NEG_SENTINEL
    }

    pub fn is_unbounded(&self) -> bool {
        self.is_unbounded_pos() || self.is_unbounded_neg()
    }

    /// Returns a positive unbounded timestamp value.
    pub fn unbounded_pos() -> Self {
        Self(TIMESTAMP_UB_POS_SENTINEL)
    }

    /// Returns a negative unbounded timestamp value.
    pub fn unbounded_neg() -> Self {
        Self(TIMESTAMP_UB_NEG_SENTINEL)
    }

    pub fn as_i64(self) -> i64 {
        self.0
    }
}

impl std::fmt::Display for Timestamp {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.is_unbounded_pos() {
            return write!(f, "+unbounded");
        } else if self.is_unbounded_neg() {
            return write!(f, "-unbounded");
        }
        write!(f, "{}", self.0)
    }
}

impl std::ops::Add<std::time::Duration> for Timestamp {
    type Output = Self;
    fn add(self, rhs: std::time::Duration) -> Self::Output {
        Self(self.0 + (rhs.as_nanos() as i64))
    }
}

impl From<i64> for Timestamp {
    fn from(value: i64) -> Self {
        Timestamp(value)
    }
}

impl From<Timestamp> for i64 {
    fn from(ts: Timestamp) -> Self {
        ts.0
    }
}

impl TryFrom<jiff::Timestamp> for Timestamp {
    type Error = Error;

    fn try_from(datetime: jiff::Timestamp) -> Result<Self, Error> {
        i64::try_from(datetime.as_nanosecond())
            .map(Self)
            .map_err(|_| {
                Error::unsupported_time(format!(
                    "{datetime} is outside the supported range, from 1677-09-21 to 2262-04-11"
                ))
            })
    }
}

/// Represents a half-open interval of time, with [`start`](Self::start) included and
/// [`end`](Self::end) excluded.
///
/// This struct defines a range `[start, end)`. A timestamp `t` is considered
/// contained within this range if `start <= t < end`.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct TimestampRange {
    pub start: Timestamp,
    pub end: Timestamp,
}

impl TimestampRange {
    pub fn unbounded() -> Self {
        Self::between(Timestamp::unbounded_neg(), Timestamp::unbounded_pos())
    }

    pub fn between(start: Timestamp, end: Timestamp) -> Self {
        Self { start, end }
    }

    pub fn starting_at(start: Timestamp) -> Self {
        Self {
            start,
            end: Timestamp::unbounded_pos(),
        }
    }

    pub fn ending_at(end: Timestamp) -> Self {
        Self {
            start: Timestamp::unbounded_neg(),
            end,
        }
    }

    /// Returns true is both start and end are unbounded timestamps.
    pub fn is_unbounded(&self) -> bool {
        self.start.is_unbounded() && self.end.is_unbounded()
    }

    /// Check if the timestamp range is empty (i.e. start >= end).
    pub fn is_empty(&self) -> bool {
        self.start >= self.end
    }
}

impl std::fmt::Display for TimestampRange {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} -> {}", self.start, self.end)
    }
}

impl std::fmt::Debug for TimestampRange {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(self, f)
    }
}

/// `DateTime` format used by mosaico.
#[derive(Debug)]
pub struct DateTime(jiff::Timestamp);

impl DateTime {
    pub fn now() -> Self {
        Self(jiff::Timestamp::now())
    }

    pub fn fmt_to_ms(&self) -> String {
        self.0.strftime("%Y%m%d%H%M%S%3f").to_string()
    }
}

impl std::fmt::Display for DateTime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0.strftime("%Y-%m-%d %H:%M UTC"))
    }
}

impl From<Timestamp> for DateTime {
    fn from(value: Timestamp) -> Self {
        Self(
            jiff::Timestamp::from_nanosecond(i128::from(value.0))
                .expect("an i64 of nanoseconds is always a valid timestamp"),
        )
    }
}

/// Utility type to accept only non-negative durations (u32).
#[derive(Debug, Clone, Copy)]
pub struct Duration(jiff::SignedDuration);

impl Duration {
    pub const fn seconds(secs: u32) -> Self {
        Self(jiff::SignedDuration::from_secs(secs as i64))
    }

    pub const fn minutes(mins: u32) -> Self {
        Self(jiff::SignedDuration::from_mins(mins as i64))
    }

    pub const fn hours(hours: u32) -> Self {
        Self(jiff::SignedDuration::from_hours(hours as i64))
    }

    pub const fn days(days: u32) -> Self {
        Self(jiff::SignedDuration::from_hours(days as i64 * 24))
    }
}

impl Deref for Duration {
    type Target = jiff::SignedDuration;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timestamp_bounds_check() {
        let ub_pos = Timestamp::unbounded_pos();
        let ub_neg = Timestamp::unbounded_neg();
        let ts: Timestamp = 1234567.into();

        assert!(ub_pos.is_unbounded_pos());
        assert!(ub_pos.is_unbounded());

        assert!(ub_neg.is_unbounded_neg());
        assert!(ub_neg.is_unbounded());

        assert!(!ts.is_unbounded());
        assert!(!ts.is_unbounded_pos());
        assert!(!ts.is_unbounded_neg());
    }

    #[test]
    fn timestamp_range_bounds_check() {
        let lb = 10000;
        let ub = 11000;

        let ts_lb_ub = TimestampRange::between(lb.into(), ub.into());
        assert!(!ts_lb_ub.is_unbounded());

        let ts_ub = TimestampRange::ending_at(lb.into());
        assert!(!ts_ub.is_unbounded());

        let ts_ub_2 = TimestampRange::between(Timestamp::unbounded_neg(), ub.into());
        assert!(!ts_ub_2.is_unbounded());

        let ts_lb = TimestampRange::starting_at(lb.into());
        assert!(!ts_lb.is_unbounded());

        let ts_lb_2 = TimestampRange::between(ub.into(), Timestamp::unbounded_pos());
        assert!(!ts_lb_2.is_unbounded());

        let ts_unbounded =
            TimestampRange::between(Timestamp::unbounded_neg(), Timestamp::unbounded_pos());
        assert!(ts_unbounded.is_unbounded());

        let ts_unbounded = TimestampRange::starting_at(Timestamp::unbounded_pos());
        assert!(ts_unbounded.is_unbounded());

        let ts_unbounded = TimestampRange::ending_at(Timestamp::unbounded_neg());
        assert!(ts_unbounded.is_unbounded());
    }

    #[test]
    fn timestamp_range_empty() {
        let ts_empty = TimestampRange::between(11000.into(), 10000.into());
        assert!(ts_empty.is_empty());

        let ts_empty = TimestampRange::between(11000.into(), Timestamp::unbounded_neg());
        assert!(ts_empty.is_empty());

        let ts_empty = TimestampRange::between(Timestamp::unbounded_pos(), 1000.into());
        assert!(ts_empty.is_empty());

        let ts_empty =
            TimestampRange::between(Timestamp::unbounded_pos(), Timestamp::unbounded_neg());
        assert!(ts_empty.is_empty());
    }
}
