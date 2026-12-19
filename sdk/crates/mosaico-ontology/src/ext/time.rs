use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mosaico_core::{Error, Result};

use crate::Time;

const NANOS: i128 = 1_000_000_000;

impl Time {
    /// Converts a number of seconds, such as seconds since the Unix epoch, to a [`Time`].
    ///
    /// The fraction is rounded to the nearest nanosecond. `nanoseconds` is never negative, so
    /// a negative value rounds `seconds` down: -1.5 gives `seconds` -2 and `nanoseconds`
    /// 500,000,000.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::InvalidArgument`](mosaico_core::ErrorKind::InvalidArgument)
    /// if `seconds` is not finite or does not fit in the `i32` seconds of [`Time`], which
    /// span 1901-12-13 to 2038-01-19 when counted from the Unix epoch.
    #[allow(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "the seconds are checked to fit an i32 first, and the nanoseconds are below one billion"
    )]
    pub fn from_float(seconds: f64) -> Result<Self> {
        if !seconds.is_finite() {
            return Err(Error::invalid_argument(format!(
                "time must be a finite number of seconds, got {seconds}"
            )));
        }
        let mut whole = seconds.floor();
        let mut nanoseconds = ((seconds - whole) * 1e9).round_ties_even();
        if nanoseconds >= 1e9 {
            whole += 1.0;
            nanoseconds = 0.0;
        }
        if whole < f64::from(i32::MIN) || whole > f64::from(i32::MAX) {
            return Err(out_of_range(format_args!("{seconds:?}")));
        }
        Ok(Self {
            seconds: whole as i32,
            nanoseconds: nanoseconds as u32,
        })
    }

    /// Converts a number of milliseconds to a [`Time`], exactly.
    ///
    /// A negative value rounds `seconds` down and keeps `nanoseconds` positive, as in
    /// [`from_float`](Self::from_float).
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::InvalidArgument`](mosaico_core::ErrorKind::InvalidArgument)
    /// if the value does not fit in the `i32` seconds of [`Time`].
    pub fn from_milliseconds(milliseconds: i64) -> Result<Self> {
        split(i128::from(milliseconds) * 1_000_000)
    }

    /// Converts a number of nanoseconds to a [`Time`], exactly.
    ///
    /// It accepts the nanoseconds since the Unix epoch of a [`mosaico_core::Timestamp`],
    /// given by [`Timestamp::as_ns`](mosaico_core::Timestamp::as_ns). A negative value
    /// rounds `seconds` down and keeps `nanoseconds` positive, as in
    /// [`from_float`](Self::from_float).
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::InvalidArgument`](mosaico_core::ErrorKind::InvalidArgument)
    /// if the value does not fit in the `i32` seconds of [`Time`].
    pub fn from_nanoseconds(nanoseconds: i64) -> Result<Self> {
        split(i128::from(nanoseconds))
    }

    /// Converts a [`SystemTime`] to a [`Time`] counted from the Unix epoch, exactly.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::InvalidArgument`](mosaico_core::ErrorKind::InvalidArgument)
    /// if `time` is outside the range of [`Time`]: 1901-12-13 to 2038-01-19.
    pub fn from_datetime(time: SystemTime) -> Result<Self> {
        split(match time.duration_since(UNIX_EPOCH) {
            Ok(after) => i128::try_from(after.as_nanos()).unwrap_or(i128::MAX),
            Err(before) => -i128::try_from(before.duration().as_nanos()).unwrap_or(i128::MAX),
        })
    }

    /// Returns the current time of the system clock, counted from the Unix epoch.
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::InvalidArgument`](mosaico_core::ErrorKind::InvalidArgument)
    /// if the clock is outside the range of [`Time`]: 1901-12-13 to 2038-01-19.
    pub fn now() -> Result<Self> {
        Self::from_datetime(SystemTime::now())
    }

    /// Returns the time as a number of seconds.
    ///
    /// An `f64` cannot hold every nanosecond of a present-day time, so the result may lose
    /// sub-microsecond precision.
    #[must_use]
    pub fn to_float(&self) -> f64 {
        f64::from(self.seconds) + f64::from(self.nanoseconds) * 1e-9
    }

    /// Returns the time as a number of milliseconds, rounded down.
    #[must_use]
    pub fn to_milliseconds(&self) -> i64 {
        i64::from(self.seconds) * 1_000 + i64::from(self.nanoseconds / 1_000_000)
    }

    /// Returns the time as a number of nanoseconds, exactly.
    ///
    /// For a time counted from the Unix epoch this is the value of a
    /// [`mosaico_core::Timestamp`], so it can be passed as the timestamp of
    /// [`TopicDataWriter::push`](mosaico_core::TopicDataWriter::push).
    #[must_use]
    pub fn to_nanoseconds(&self) -> i64 {
        i64::from(self.seconds) * 1_000_000_000 + i64::from(self.nanoseconds)
    }

    /// Converts the time, counted from the Unix epoch, to a [`SystemTime`].
    ///
    /// # Errors
    ///
    /// Fails with [`ErrorKind::InvalidArgument`](mosaico_core::ErrorKind::InvalidArgument)
    /// if the platform cannot represent the time as a [`SystemTime`].
    pub fn to_datetime(&self) -> Result<SystemTime> {
        let nanoseconds = self.to_nanoseconds();
        let offset = Duration::from_nanos(nanoseconds.unsigned_abs());
        if nanoseconds >= 0 {
            UNIX_EPOCH.checked_add(offset)
        } else {
            UNIX_EPOCH.checked_sub(offset)
        }
        .ok_or_else(|| {
            Error::invalid_argument(format!(
                "time {nanoseconds} ns from the epoch is not a SystemTime on this platform"
            ))
        })
    }
}

#[allow(
    clippy::cast_possible_truncation,
    reason = "rem_euclid leaves a value below one billion, which fits a u32"
)]
fn split(nanoseconds: i128) -> Result<Time> {
    Ok(Time {
        seconds: in_range(nanoseconds.div_euclid(NANOS))?,
        nanoseconds: nanoseconds.rem_euclid(NANOS) as u32,
    })
}

fn in_range(seconds: i128) -> Result<i32> {
    i32::try_from(seconds).map_err(|_| out_of_range(seconds))
}

fn out_of_range(seconds: impl std::fmt::Display) -> Error {
    Error::invalid_argument(format!(
        "time of {seconds} s outside the range of Time, whose seconds are an i32 (1901-12-13 to 2038-01-19)"
    ))
}
