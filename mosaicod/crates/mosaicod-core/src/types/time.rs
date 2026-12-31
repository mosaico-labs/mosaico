use std::time::{SystemTime, UNIX_EPOCH};

use crate::Error;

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
    #[must_use]
    #[allow(
        clippy::cast_possible_truncation,
        reason = "preserve the existing nanosecond conversion until overflow handling is defined"
    )]
    pub fn now() -> Self {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect(
                "unable to retrieve system time from unix epoch, the Beatles are still together?",
            )
            .as_nanos() as i64;
        Self(now)
    }

    #[must_use]
    pub fn as_i64(self) -> i64 {
        self.0
    }
}

impl std::fmt::Display for Timestamp {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::ops::Add<std::time::Duration> for Timestamp {
    type Output = Self;
    #[allow(
        clippy::cast_possible_truncation,
        reason = "preserve the existing nanosecond conversion until overflow handling is defined"
    )]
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
///
/// A bound set to `None` is unbounded: the range has no start or no end.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct TimestampRange {
    pub start: Option<Timestamp>,
    pub end: Option<Timestamp>,
}

impl TimestampRange {
    #[must_use]
    pub fn unbounded() -> Self {
        Self {
            start: None,
            end: None,
        }
    }

    #[must_use]
    pub fn between(start: Timestamp, end: Timestamp) -> Self {
        Self {
            start: Some(start),
            end: Some(end),
        }
    }

    #[must_use]
    pub fn starting_at(start: Timestamp) -> Self {
        Self {
            start: Some(start),
            end: None,
        }
    }

    #[must_use]
    pub fn ending_at(end: Timestamp) -> Self {
        Self {
            start: None,
            end: Some(end),
        }
    }

    /// Returns true if both start and end are unbounded.
    #[must_use]
    pub fn is_unbounded(&self) -> bool {
        self.start.is_none() && self.end.is_none()
    }

    /// Check if the timestamp range is empty (i.e. start >= end).
    #[must_use]
    pub fn is_empty(&self) -> bool {
        match (self.start, self.end) {
            (Some(start), Some(end)) => start >= end,
            _ => false,
        }
    }
}

impl std::fmt::Display for TimestampRange {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.start {
            Some(start) => write!(f, "{start}")?,
            None => write!(f, "-unbounded")?,
        }
        write!(f, " -> ")?;
        match self.end {
            Some(end) => write!(f, "{end}"),
            None => write!(f, "+unbounded"),
        }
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
    #[must_use]
    pub fn now() -> Self {
        Self(jiff::Timestamp::now())
    }

    #[must_use]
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timestamp_range_bounds_check() {
        let lb = 10000;
        let ub = 11000;

        let ts_lb_ub = TimestampRange::between(lb.into(), ub.into());
        assert!(!ts_lb_ub.is_unbounded());

        let ending_at = TimestampRange::ending_at(ub.into());
        assert!(!ending_at.is_unbounded());

        let starting_at = TimestampRange::starting_at(lb.into());
        assert!(!starting_at.is_unbounded());

        assert!(TimestampRange::unbounded().is_unbounded());
    }

    /// `i64::MIN` and `i64::MAX` are valid timestamps, not unbounded values.
    #[test]
    fn timestamp_range_with_extreme_values_is_bounded() {
        let ts_range = TimestampRange::between(i64::MIN.into(), i64::MAX.into());
        assert!(!ts_range.is_unbounded());
        assert!(!ts_range.is_empty());
        assert_eq!(ts_range.start, Some(i64::MIN.into()));
        assert_eq!(ts_range.end, Some(i64::MAX.into()));
    }

    #[test]
    fn timestamp_range_empty() {
        let ts_empty = TimestampRange::between(11000.into(), 10000.into());
        assert!(ts_empty.is_empty());

        let ts_empty = TimestampRange::between(10000.into(), 10000.into());
        assert!(ts_empty.is_empty());

        assert!(!TimestampRange::starting_at(11000.into()).is_empty());
        assert!(!TimestampRange::ending_at(10000.into()).is_empty());
        assert!(!TimestampRange::unbounded().is_empty());
    }

    #[test]
    fn timestamp_range_display() {
        assert_eq!(
            TimestampRange::between(10.into(), 20.into()).to_string(),
            "10 -> 20"
        );
        assert_eq!(
            TimestampRange::starting_at(10.into()).to_string(),
            "10 -> +unbounded"
        );
        assert_eq!(
            TimestampRange::ending_at(20.into()).to_string(),
            "-unbounded -> 20"
        );
    }
}
