use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mosaico_core::{ErrorKind, Result};
use mosaico_ontology::Time;

fn time(seconds: i32, nanoseconds: u32) -> Time {
    Time {
        seconds,
        nanoseconds,
    }
}

#[test]
fn from_float_parity() -> Result<()> {
    for (value, seconds, nanoseconds) in [
        (0.0, 0, 0),
        (-0.0, 0, 0),
        (1.5, 1, 500_000_000),
        (-1.5, -2, 500_000_000),
        (0.1, 0, 100_000_000),
        (-0.1, -1, 900_000_000),
        (1.000_000_000_5, 1, 1),
        (2.000_000_000_5, 2, 1),
        (5e-10, 0, 0),
        (2.5e-9, 0, 2),
        (3.5e-9, 0, 4),
        (1.999_999_999_5, 2, 0),
        (1_700_000_000.123_456_7, 1_700_000_000, 123_456_717),
        (-1e-10, 0, 0),
        (1e-10, 0, 0),
        (-0.999_999_999_9, -1, 0),
        (2_147_483_647.0, i32::MAX, 0),
        (-2_147_483_648.0, i32::MIN, 0),
    ] {
        assert_eq!(
            Time::from_float(value)?,
            time(seconds, nanoseconds),
            "{value:e}"
        );
    }
    Ok(())
}

#[test]
fn from_integers_parity() -> Result<()> {
    for (ns, seconds, nanoseconds) in [
        (0, 0, 0),
        (1, 0, 1),
        (-1, -1, 999_999_999),
        (999_999_999, 0, 999_999_999),
        (1_000_000_000, 1, 0),
        (-1_000_000_000, -1, 0),
        (-1_000_000_001, -2, 999_999_999),
        (1_700_000_000_123_456_789, 1_700_000_000, 123_456_789),
        (2_147_483_647_999_999_999, i32::MAX, 999_999_999),
        (-2_147_483_648_000_000_000, i32::MIN, 0),
    ] {
        let made = Time::from_nanoseconds(ns)?;
        assert_eq!(made, time(seconds, nanoseconds), "{ns}");
        assert_eq!(made.to_nanoseconds(), ns);
    }
    for (ms, seconds, nanoseconds) in [
        (0, 0, 0),
        (1, 0, 1_000_000),
        (-1, -1, 999_000_000),
        (1999, 1, 999_000_000),
        (-1999, -2, 1_000_000),
        (1_700_000_000_123, 1_700_000_000, 123_000_000),
        (2_147_483_647_999, i32::MAX, 999_000_000),
        (-2_147_483_648_000, i32::MIN, 0),
    ] {
        let made = Time::from_milliseconds(ms)?;
        assert_eq!(made, time(seconds, nanoseconds), "{ms}");
        assert_eq!(made.to_milliseconds(), ms);
    }
    Ok(())
}

#[test]
fn to_values_parity() {
    for (seconds, nanoseconds, ns, ms, float) in [
        (0, 0, 0, 0, 0.0_f64),
        (1, 500_000_000, 1_500_000_000, 1500, 1.5),
        (-1, 999_999_999, -1, -1, -9.999_999_717_180_685e-10),
        (
            i32::MAX,
            999_999_999,
            2_147_483_647_999_999_999,
            2_147_483_647_999,
            2_147_483_648.0,
        ),
        (
            i32::MIN,
            0,
            -2_147_483_648_000_000_000,
            -2_147_483_648_000,
            -2_147_483_648.0,
        ),
        (
            1_700_000_000,
            123_456_789,
            1_700_000_000_123_456_789,
            1_700_000_000_123,
            1_700_000_000.123_456_7,
        ),
        (-2, 1, -1_999_999_999, -2000, -1.999_999_999),
        (0, 3, 3, 0, 3.000_000_000_000_000_4e-9),
        (0, 7, 7, 0, 7.000_000_000_000_001e-9),
    ] {
        let value = time(seconds, nanoseconds);
        assert_eq!(value.to_nanoseconds(), ns, "{value:?}");
        assert_eq!(value.to_milliseconds(), ms, "{value:?}");
        assert_eq!(value.to_float().to_bits(), float.to_bits(), "{value:?}");
    }
}

#[test]
fn out_of_range_refused() {
    let late = UNIX_EPOCH + Duration::from_secs(1 << 31);
    let early = UNIX_EPOCH - Duration::new(1 << 31, 100);
    let far = Duration::new(18_446_744_073, 709_551_616);
    let mut errors = vec![
        Time::from_float(2_147_483_648.0).unwrap_err(),
        Time::from_float(-2_147_483_648.5).unwrap_err(),
        Time::from_float(f64::MAX).unwrap_err(),
        Time::from_nanoseconds(2_147_483_648_000_000_000).unwrap_err(),
        Time::from_nanoseconds(-2_147_483_648_000_000_001).unwrap_err(),
        Time::from_nanoseconds(i64::MIN).unwrap_err(),
        Time::from_milliseconds(2_147_483_648_000).unwrap_err(),
        Time::from_milliseconds(-2_147_483_648_001).unwrap_err(),
        Time::from_milliseconds(i64::MAX).unwrap_err(),
        Time::from_datetime(late).unwrap_err(),
        Time::from_datetime(early).unwrap_err(),
        Time::from_datetime(UNIX_EPOCH + far).unwrap_err(),
    ];
    if let Some(before) = UNIX_EPOCH.checked_sub(far) {
        errors.push(Time::from_datetime(before).unwrap_err());
    }
    for error in errors {
        assert_eq!(error.kind(), ErrorKind::InvalidArgument, "{error}");
        assert!(error.to_string().contains("2038-01-19"), "{error}");
    }
    for (value, shown) in [
        (2_147_483_648.0, "2147483648.0"),
        (-2_147_483_648.5, "-2147483648.5"),
        (1e300, "1e300"),
        (f64::MAX, "1.7976931348623157e308"),
    ] {
        let error = Time::from_float(value).unwrap_err();
        assert!(
            error
                .to_string()
                .starts_with(&format!("time of {shown} s ")),
            "{error}"
        );
    }
}

#[test]
fn non_finite_refused() {
    for value in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        let error = Time::from_float(value).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidArgument, "{error}");
        assert!(error.to_string().contains("finite"), "{error}");
    }
}

#[test]
#[cfg_attr(windows, ignore = "SystemTime counts steps of 100 ns on Windows")]
fn datetime_round_trip() -> Result<()> {
    for (value, instant) in [
        (time(0, 0), UNIX_EPOCH),
        (
            time(1_700_000_000, 123_456_789),
            UNIX_EPOCH + Duration::new(1_700_000_000, 123_456_789),
        ),
        (time(-1, 999_999_999), UNIX_EPOCH - Duration::from_nanos(1)),
        (time(i32::MIN, 0), UNIX_EPOCH - Duration::from_secs(1 << 31)),
        (
            time(i32::MAX, 999_999_999),
            UNIX_EPOCH + Duration::new(i32::MAX as u64, 999_999_999),
        ),
    ] {
        assert_eq!(value.to_datetime()?, instant, "{value:?}");
        assert_eq!(Time::from_datetime(instant)?, value);
    }
    Ok(())
}

#[test]
fn now_reads_clock() -> Result<()> {
    let before = Time::from_datetime(SystemTime::now())?.to_nanoseconds();
    let now = Time::now()?.to_nanoseconds();
    let after = Time::from_datetime(SystemTime::now())?.to_nanoseconds();
    assert!(before <= now && now <= after, "{before} {now} {after}");
    Ok(())
}
