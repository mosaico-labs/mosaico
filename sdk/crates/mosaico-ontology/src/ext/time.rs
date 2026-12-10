use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mosaico_core::{Error, Result};

use crate::Time;

const NANOS: i128 = 1_000_000_000;

impl Time {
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

    pub fn from_milliseconds(milliseconds: i64) -> Result<Self> {
        split(i128::from(milliseconds) * 1_000_000)
    }

    pub fn from_nanoseconds(nanoseconds: i64) -> Result<Self> {
        split(i128::from(nanoseconds))
    }

    pub fn from_datetime(time: SystemTime) -> Result<Self> {
        split(match time.duration_since(UNIX_EPOCH) {
            Ok(after) => i128::try_from(after.as_nanos()).unwrap_or(i128::MAX),
            Err(before) => -i128::try_from(before.duration().as_nanos()).unwrap_or(i128::MAX),
        })
    }

    pub fn now() -> Result<Self> {
        Self::from_datetime(SystemTime::now())
    }

    pub fn to_float(&self) -> f64 {
        f64::from(self.seconds) + f64::from(self.nanoseconds) * 1e-9
    }

    pub fn to_milliseconds(&self) -> i64 {
        i64::from(self.seconds) * 1_000 + i64::from(self.nanoseconds / 1_000_000)
    }

    pub fn to_nanoseconds(&self) -> i64 {
        i64::from(self.seconds) * 1_000_000_000 + i64::from(self.nanoseconds)
    }

    pub fn to_datetime(&self) -> Result<SystemTime> {
        let nanoseconds = self.to_nanoseconds();
        let offset = Duration::from_nanos(nanoseconds.unsigned_abs());
        match nanoseconds >= 0 {
            true => UNIX_EPOCH.checked_add(offset),
            false => UNIX_EPOCH.checked_sub(offset),
        }
        .ok_or_else(|| {
            Error::invalid_argument(format!(
                "time {nanoseconds} ns from the epoch is not a SystemTime on this platform"
            ))
        })
    }
}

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
