use rand::{RngExt, distr::Alphabetic, distr::Alphanumeric};

/// Generates a random string containing alphabetic chars of a given `length`.
///
/// # Panics
/// Panics if `length` is zero.
#[must_use]
pub fn alphabetic(length: usize) -> String {
    assert!(length > 0);

    let mut rng = rand::rng();
    (0..length)
        .map(move |_| rng.sample(Alphabetic) as char)
        .collect()
}

/// Generates a random string containing alphanumeric chars, of a given `length`.
///
/// # Panics
/// Panics if `length` is zero.
#[must_use]
pub fn alphanumeric(length: usize) -> String {
    assert!(length > 0);

    let mut rng = rand::rng();
    (0..length)
        .map(move |_| rng.sample(Alphanumeric) as char)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn random_alphabetic_string() {
        for length in [1, 10] {
            let value = alphabetic(length);
            assert_eq!(value.len(), length);
            assert!(value.bytes().all(|b| b.is_ascii_alphabetic()));
        }
    }

    #[test]
    fn random_alphanumeric_string() {
        for length in [1, 10] {
            let value = alphanumeric(length);
            assert_eq!(value.len(), length);
            assert!(value.bytes().all(|b| b.is_ascii_alphanumeric()));
        }
    }

    #[test]
    #[should_panic(expected = "length > 0")]
    fn alphabetic_zero_length() {
        let _ = alphabetic(0);
    }

    #[test]
    #[should_panic(expected = "length > 0")]
    fn alphanumeric_zero_length() {
        let _ = alphanumeric(0);
    }
}
