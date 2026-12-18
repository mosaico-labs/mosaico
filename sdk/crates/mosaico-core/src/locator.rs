//! The names of sequences and topics: how they are normalized and checked, and how they form the
//! locators that identify them on the server.

use crate::error::{Error, ErrorKind, Result};

/// Returns the normalized form of a topic name.
///
/// The normalized form starts with one `/` and has no empty segment, no `.` segment and no
/// trailing `/`: `imu`, `/imu/` and `./imu` all become `/imu`, and `sensors//imu` becomes
/// `/sensors/imu`. `..` segments are kept as they are. The methods of the SDK normalize the
/// topic names they are given this way, so `imu` and `/imu` name the same topic.
///
/// It does not check the name: an empty name becomes `/`. A new topic needs a valid name: after
/// its leading `/`, the normalized name must begin with an ASCII letter or digit and hold only
/// ASCII letters, digits, `-`, `_` and `/`.
#[must_use]
pub fn topic_name(raw: &str) -> String {
    let parts: Vec<&str> = raw
        .split('/')
        .filter(|part| !part.is_empty() && *part != ".")
        .collect();
    format!("/{}", parts.join("/"))
}

pub(crate) fn sequence_name(raw: &str) -> Result<&str> {
    let name = raw.trim_matches('/');
    if name.contains('/') {
        return Err(Error::new(
            ErrorKind::InvalidArgument,
            format!("invalid sequence name '{raw}': '/' is not allowed"),
        ));
    }
    Ok(name)
}

pub(crate) fn topic_locator(sequence: &str, topic: &str) -> Result<String> {
    Ok(format!("{}{}", sequence_name(sequence)?, topic_name(topic)))
}

/// Checks that a name is valid for a new sequence.
///
/// A valid name is not empty, begins with an ASCII letter or digit, and holds only ASCII
/// letters, digits, `-` and `_`. [`MosaicoClient::sequence_create`] makes the same check.
///
/// # Errors
///
/// [`ErrorKind::InvalidArgument`] when the name is not valid. The message says why.
///
/// [`MosaicoClient::sequence_create`]: crate::MosaicoClient::sequence_create
#[doc(hidden)]
pub fn check_sequence_name(raw: &str) -> Result<()> {
    new_sequence_name(raw).map(drop)
}

pub(crate) fn new_sequence_name(raw: &str) -> Result<&str> {
    if raw.contains('/') {
        return Err(Error::new(
            ErrorKind::InvalidArgument,
            format!("invalid sequence name '{raw}': '/' is not allowed"),
        ));
    }
    check_new_name("sequence", raw, raw, false)?;
    Ok(raw)
}

pub(crate) fn new_topic_name(raw: &str) -> Result<String> {
    let name = topic_name(raw);
    check_new_name("topic", raw, &name[1..], true)?;
    Ok(name)
}

fn check_new_name(kind: &str, raw: &str, name: &str, nested: bool) -> Result<()> {
    let invalid = |reason: String| Error::new(ErrorKind::InvalidArgument, reason);
    if raw.is_empty() {
        return Err(invalid(format!("empty {kind} name")));
    }
    if name.is_empty() {
        return Err(invalid(format!(
            "invalid {kind} name '{raw}': empty after '/' removal"
        )));
    }
    if !name.starts_with(|c: char| c.is_ascii_alphanumeric()) {
        return Err(invalid(format!(
            "invalid {kind} name '{raw}': it must begin with a letter or a number"
        )));
    }
    let unsupported: Vec<char> = name
        .chars()
        .filter(|&c| !(c.is_ascii_alphanumeric() || c == '-' || c == '_' || (nested && c == '/')))
        .collect();
    if !unsupported.is_empty() {
        return Err(invalid(format!(
            "invalid {kind} name '{raw}': unsupported characters {unsupported:?}"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn topic_name_normalization() {
        assert_eq!(topic_name("imu"), "/imu");
        assert_eq!(topic_name("/sensors//imu/"), "/sensors/imu");
        assert_eq!(topic_name("./sensors/./imu"), "/sensors/imu");
        assert_eq!(topic_name(""), "/");
    }

    #[test]
    fn topic_name_rules() {
        assert_eq!(
            new_topic_name("/sensors//imu_1-a/").unwrap(),
            "/sensors/imu_1-a"
        );
        for bad in [
            "", "/", "//", "_imu", "-imu", "imu cam", "imu.raw", "a/../b", "càm", "a:b",
        ] {
            let error = new_topic_name(bad).unwrap_err();
            assert_eq!(error.kind(), ErrorKind::InvalidArgument, "{bad}");
        }
    }

    #[test]
    fn sequence_name_rules() {
        assert_eq!(new_sequence_name("run_01-a").unwrap(), "run_01-a");
        for bad in [
            "", "/", "a/b", "/run", "run/", "/run/", "_run", "run 1", "run.1", "rün",
        ] {
            let error = new_sequence_name(bad).unwrap_err();
            assert_eq!(error.kind(), ErrorKind::InvalidArgument, "{bad}");
        }
    }
}
