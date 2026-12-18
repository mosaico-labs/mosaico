//! Timestamps in nanoseconds, and the time ranges that reads and queries take.

use std::fmt;
use std::ops::{Range, RangeFrom, RangeFull, RangeTo};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::comm::proto;
use crate::error::{Error, Result};

/// A point in time, in nanoseconds since the Unix epoch (1970-01-01 00:00:00 UTC).
///
/// It holds an `i64`, so it spans from 1677-09-21 to 2262-04-11, and times before the epoch
/// are negative. It converts from and to `i64` nanoseconds and [`SystemTime`]; the conversion
/// from [`SystemTime`] fails with
/// [`ErrorKind::InvalidArgument`](crate::ErrorKind::InvalidArgument) outside that span. Its
/// [`Display`](fmt::Display) form is the number of nanoseconds.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(transparent)]
pub struct Timestamp(i64);

impl Timestamp {
    /// The earliest timestamp, `i64::MIN` nanoseconds, in 1677-09-21.
    pub const MIN: Self = Self(i64::MIN);
    /// The latest timestamp, `i64::MAX` nanoseconds, in 2262-04-11.
    pub const MAX: Self = Self(i64::MAX);

    /// Creates a timestamp from nanoseconds since the Unix epoch.
    #[must_use]
    pub const fn from_ns(ns: i64) -> Self {
        Self(ns)
    }

    /// Returns the nanoseconds since the Unix epoch.
    #[must_use]
    pub const fn as_ns(self) -> i64 {
        self.0
    }

    pub(crate) fn parse_utc(text: &str) -> Option<Self> {
        let text = [" UTC", "Z", "+00:00"]
            .iter()
            .find_map(|zone| text.strip_suffix(zone))
            .unwrap_or(text);
        let (date, time) = text.split_once([' ', 'T'])?;
        let mut date = date.split('-');
        let year: i64 = digits(date.next()?, 4)?;
        let month: u32 = digits(date.next()?, 2)?;
        let day: u32 = digits(date.next()?, 2)?;
        let (clock, fraction) = match time.split_once('.') {
            Some((clock, fraction)) => (clock, Some(fraction)),
            None => (time, None),
        };
        let mut clock = clock.split(':');
        let hour: i64 = digits(clock.next()?, 2)?;
        let minute: i64 = digits(clock.next()?, 2)?;
        let second: i64 = match clock.next() {
            Some(second) => digits(second, 2)?,
            None if fraction.is_none() => 0,
            None => return None,
        };
        let nanos = match fraction {
            Some(f) if (1..=9).contains(&f.len()) => {
                digits::<i64>(f, f.len())? * 10_i64.pow(u32::try_from(9 - f.len()).ok()?)
            }
            Some(_) => return None,
            None => 0,
        };
        let valid = date.next().is_none()
            && clock.next().is_none()
            && (1..=12).contains(&month)
            && (1..=days_in_month(year, month)).contains(&day)
            && hour < 24
            && minute < 60
            && second < 60;
        if !valid {
            return None;
        }
        let seconds =
            days_from_civil(year, month, day) * 86_400 + hour * 3_600 + minute * 60 + second;
        let ns = i128::from(seconds) * 1_000_000_000 + i128::from(nanos);
        i64::try_from(ns).ok().map(Self)
    }
}

fn digits<T: std::str::FromStr>(text: &str, width: usize) -> Option<T> {
    if text.len() != width || !text.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    text.parse().ok()
}

fn days_in_month(year: i64, month: u32) -> u32 {
    match month {
        2 if year % 4 == 0 && (year % 100 != 0 || year % 400 == 0) => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let year_of_era = year - era * 400;
    let month = i64::from(month);
    let day_of_year =
        (153 * (if month > 2 { month - 3 } else { month + 9 }) + 2) / 5 + i64::from(day) - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * 146_097 + day_of_era - 719_468
}

impl From<i64> for Timestamp {
    fn from(ns: i64) -> Self {
        Self(ns)
    }
}

impl From<Timestamp> for i64 {
    fn from(timestamp: Timestamp) -> Self {
        timestamp.0
    }
}

impl TryFrom<SystemTime> for Timestamp {
    type Error = Error;

    fn try_from(time: SystemTime) -> Result<Self> {
        let ns = match time.duration_since(UNIX_EPOCH) {
            Ok(after) => i128::try_from(after.as_nanos()).unwrap_or(i128::MAX),
            Err(before) => -i128::try_from(before.duration().as_nanos()).unwrap_or(i128::MAX),
        };
        i64::try_from(ns).map(Self).map_err(|_| {
            Error::invalid_argument(
                "time outside the i64 nanosecond range (1677-09-21 to 2262-04-11)",
            )
        })
    }
}

impl From<Timestamp> for SystemTime {
    fn from(timestamp: Timestamp) -> Self {
        let magnitude = Duration::from_nanos(timestamp.0.unsigned_abs());
        if timestamp.0 >= 0 {
            UNIX_EPOCH + magnitude
        } else {
            UNIX_EPOCH - magnitude
        }
    }
}

impl fmt::Display for Timestamp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// A range of timestamps, from a start, included, to an end, excluded.
///
/// A missing bound leaves its side open, and [`TimestampRange::ALL`], the default, has neither.
/// The read methods take a range to select the rows whose timestamp is in it, and the queries
/// take one to filter by creation time.
///
/// These methods take `impl Into<TimestampRange>`, so Rust ranges of [`Timestamp`] or of `i64`
/// nanoseconds can be passed directly: `..`, `start..end`, `start..` and `..end`.
///
/// A range is checked when it is used, not when it is built: its start must be before its end,
/// where a missing start counts as `i64::MIN` and a missing end as `i64::MAX`. Otherwise the
/// method that takes it fails with
/// [`ErrorKind::InvalidArgument`](crate::ErrorKind::InvalidArgument). The
/// [`Display`](fmt::Display) form is `[start, end)`, with `..` for a missing bound.
///
/// # Examples
///
/// ```
/// use mosaico_core::{Timestamp, TimestampRange};
///
/// let start = Timestamp::from_ns(1_700_000_000_000_000_000);
/// let end = Timestamp::from_ns(start.as_ns() + 60_000_000_000);
/// let minute = TimestampRange::from(start..end);
/// assert_eq!(minute.start(), Some(start));
/// assert_eq!(TimestampRange::from(..end).start(), None);
/// assert!(TimestampRange::from(..).is_all());
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub struct TimestampRange {
    start: Option<Timestamp>,
    end: Option<Timestamp>,
}

impl TimestampRange {
    /// The range with neither a start nor an end, which selects everything.
    pub const ALL: Self = Self {
        start: None,
        end: None,
    };

    /// Creates a range from an optional start, included, and an optional end, excluded.
    ///
    /// The bounds are not checked here: see the type for when they are.
    #[must_use]
    pub const fn new(start: Option<Timestamp>, end: Option<Timestamp>) -> Self {
        Self { start, end }
    }

    /// Returns the start of the range, included, or `None` when the range has no start.
    #[must_use]
    pub const fn start(&self) -> Option<Timestamp> {
        self.start
    }

    /// Returns the end of the range, excluded, or `None` when the range has no end.
    #[must_use]
    pub const fn end(&self) -> Option<Timestamp> {
        self.end
    }

    /// Returns `true` when the range has neither a start nor an end.
    #[must_use]
    pub const fn is_all(&self) -> bool {
        self.start.is_none() && self.end.is_none()
    }

    pub(crate) fn check(&self) -> Result<()> {
        let start = self.start.unwrap_or(Timestamp::MIN);
        let end = self.end.unwrap_or(Timestamp::MAX);
        if start >= end {
            return Err(Error::invalid_argument(format!(
                "invalid time range {self}: the start must be before the end (a missing start counts as i64::MIN, a missing end as i64::MAX)"
            )));
        }
        Ok(())
    }

    pub(crate) fn to_proto(self) -> Option<proto::time::TimestampRange> {
        (!self.is_all()).then(|| proto::time::TimestampRange {
            start_ns: self.start.map(Timestamp::as_ns),
            end_ns: self.end.map(Timestamp::as_ns),
        })
    }
}

impl From<RangeFull> for TimestampRange {
    fn from(_: RangeFull) -> Self {
        Self::ALL
    }
}

impl From<Range<Timestamp>> for TimestampRange {
    fn from(range: Range<Timestamp>) -> Self {
        Self::new(Some(range.start), Some(range.end))
    }
}

impl From<RangeFrom<Timestamp>> for TimestampRange {
    fn from(range: RangeFrom<Timestamp>) -> Self {
        Self::new(Some(range.start), None)
    }
}

impl From<RangeTo<Timestamp>> for TimestampRange {
    fn from(range: RangeTo<Timestamp>) -> Self {
        Self::new(None, Some(range.end))
    }
}

impl From<Range<i64>> for TimestampRange {
    fn from(range: Range<i64>) -> Self {
        Self::new(Some(range.start.into()), Some(range.end.into()))
    }
}

impl From<RangeFrom<i64>> for TimestampRange {
    fn from(range: RangeFrom<i64>) -> Self {
        Self::new(Some(range.start.into()), None)
    }
}

impl From<RangeTo<i64>> for TimestampRange {
    fn from(range: RangeTo<i64>) -> Self {
        Self::new(None, Some(range.end.into()))
    }
}

impl fmt::Display for TimestampRange {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.start {
            Some(start) => write!(f, "[{start}, ")?,
            None => f.write_str("[.., ")?,
        }
        match self.end {
            Some(end) => write!(f, "{end})"),
            None => f.write_str("..)"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::ErrorKind;

    #[test]
    fn parse_utc_forms() {
        let minute = 1_796_046_960_000_000_000;
        let cases = [
            ("2026-11-30 13:56 UTC", minute),
            ("2026-11-30 13:56:07 UTC", minute + 7_000_000_000),
            ("2026-11-30T13:56:07.25Z", minute + 7_250_000_000),
            (
                "2026-11-30 13:56:07.123456789+00:00",
                minute + 7_123_456_789,
            ),
            ("2026-11-30 13:56", minute),
            ("1969-12-31 23:59:59.5 UTC", -500_000_000),
            ("2000-02-29 00:00 UTC", 951_782_400_000_000_000),
        ];
        for (text, ns) in cases {
            assert_eq!(
                Timestamp::parse_utc(text),
                Some(Timestamp::from_ns(ns)),
                "{text}"
            );
        }
        for text in [
            "",
            "garbage",
            "2026-13-01 00:00 UTC",
            "2026-02-30 00:00 UTC",
            "2026-11-30 24:00 UTC",
            "2026-11-30 13:56 CET",
            "2026-11-30 13:56:07.1234567890 UTC",
            "3000-01-01 00:00 UTC",
        ] {
            assert_eq!(Timestamp::parse_utc(text), None, "{text}");
        }
    }

    #[test]
    fn to_system_time() {
        for ns in [i64::MIN, -1, 0, 1, 1_796_046_960_123_456_789, i64::MAX] {
            let time = SystemTime::from(Timestamp::from_ns(ns));
            assert_eq!(Timestamp::try_from(time).unwrap(), Timestamp::from_ns(ns));
        }
        assert_eq!(
            SystemTime::from(Timestamp::from_ns(-1_500_000_000)),
            UNIX_EPOCH - Duration::from_millis(1500)
        );
    }

    fn range(r: impl Into<TimestampRange>) -> TimestampRange {
        r.into()
    }

    fn ts(ns: i64) -> Timestamp {
        Timestamp::from_ns(ns)
    }

    fn refused(r: TimestampRange) {
        assert_eq!(r.check().unwrap_err().kind(), ErrorKind::InvalidArgument);
    }

    #[test]
    fn range_from_std() {
        assert_eq!(range(..), TimestampRange::ALL);
        assert_eq!(
            range(ts(1)..ts(2)),
            TimestampRange::new(Some(ts(1)), Some(ts(2)))
        );
        assert_eq!(range(ts(1)..), TimestampRange::new(Some(ts(1)), None));
        assert_eq!(range(..ts(2)), TimestampRange::new(None, Some(ts(2))));
    }

    #[test]
    fn integer_range_infers() {
        let t0 = ts(100);
        assert_eq!(range(10..20), range(ts(10)..ts(20)));
        assert_eq!(range(5..), range(ts(5)..));
        assert_eq!(range(..7), range(..ts(7)));
        assert_eq!(
            range(t0..ts(t0.as_ns() + 60_000_000_000)).end(),
            Some(ts(60_000_000_100))
        );
        let t: i64 = 3;
        assert_eq!(range(t..t + 1).start(), Some(ts(3)));
    }

    #[test]
    fn inverted_range_refused() {
        refused(TimestampRange::new(Some(ts(20)), Some(ts(10))));
        refused(range(ts(20)..ts(10)));
    }

    #[test]
    fn equal_bounds_refused() {
        refused(range(10..10));
    }

    #[test]
    fn max_start_refused() {
        refused(range(Timestamp::MAX..));
        refused(range(i64::MAX..i64::MAX));
    }

    #[test]
    fn min_end_refused() {
        refused(range(..i64::MIN));
        refused(range(..Timestamp::MIN));
    }

    #[test]
    fn min_start_accepted() {
        assert!(range(i64::MIN..).check().is_ok());
        assert!(range(..i64::MAX).check().is_ok());
        assert!(range(..).check().is_ok());
        assert!(range(i64::MIN..i64::MAX).check().is_ok());
    }

    #[test]
    fn all_sends_nothing() {
        assert_eq!(TimestampRange::ALL.to_proto(), None);
        assert!(TimestampRange::default().is_all());
    }

    #[test]
    fn bounds_to_proto() {
        let proto = range(5..).to_proto().unwrap();
        assert_eq!((proto.start_ns, proto.end_ns), (Some(5), None));
        let proto = range(..9).to_proto().unwrap();
        assert_eq!((proto.start_ns, proto.end_ns), (None, Some(9)));
        let proto = range(-3..9).to_proto().unwrap();
        assert_eq!((proto.start_ns, proto.end_ns), (Some(-3), Some(9)));
    }

    #[test]
    fn range_display() {
        assert_eq!(range(1..2).to_string(), "[1, 2)");
        assert_eq!(range(1..).to_string(), "[1, ..)");
        assert_eq!(range(..2).to_string(), "[.., 2)");
        assert_eq!(range(..).to_string(), "[.., ..)");
        assert!(
            range(3..3)
                .check()
                .unwrap_err()
                .to_string()
                .contains("[3, 3)")
        );
    }

    #[test]
    fn system_time_roundtrip() {
        let after = UNIX_EPOCH + Duration::from_nanos(1_700_000_000_123_456_789);
        assert_eq!(
            Timestamp::try_from(after).unwrap(),
            ts(1_700_000_000_123_456_789)
        );
        let before = UNIX_EPOCH - Duration::from_nanos(5);
        assert_eq!(Timestamp::try_from(before).unwrap(), ts(-5));
        assert_eq!(Timestamp::try_from(UNIX_EPOCH).unwrap(), ts(0));
        let min = UNIX_EPOCH - Duration::from_nanos(i64::MIN.unsigned_abs());
        assert_eq!(Timestamp::try_from(min).unwrap(), Timestamp::MIN);
    }

    #[test]
    fn system_time_out_of_range() {
        let late = UNIX_EPOCH + Duration::from_nanos(i64::MAX as u64) + Duration::from_nanos(1);
        let error = Timestamp::try_from(late).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidArgument);
        let early = UNIX_EPOCH - Duration::from_nanos(i64::MIN.unsigned_abs() + 1);
        assert!(Timestamp::try_from(early).is_err());
    }
}
