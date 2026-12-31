//! Conversion of the `match` patterns into regexes.

use mosaicod_core::types::{CharClass, ClassMember, Glob, GlobError, GlobPart};

use crate::Error;

/// The longest pattern accepted in a `match` condition, in bytes.
const MAX_MATCH_PATTERN_LENGTH: usize = 256;

/// Parses the pattern of a `match` condition on `field`.
///
/// # Errors
///
/// Returns [`Error::empty_pattern`] for an empty pattern, [`Error::pattern_too_long`] for a
/// pattern longer than `MAX_MATCH_PATTERN_LENGTH` bytes, and [`Error::malformed_pattern`] for
/// any other pattern that [`Glob`] rejects, naming `field` in each.
pub fn parse_glob(pattern: &str, field: String) -> Result<Glob, Error> {
    if pattern.len() > MAX_MATCH_PATTERN_LENGTH {
        return Err(Error::pattern_too_long(field));
    }
    pattern.parse().map_err(|err| match err {
        GlobError::Empty => Error::empty_pattern(field),
        err
        @ (GlobError::UnclosedClass | GlobError::InvalidRange(..) | GlobError::NulCharacter) => {
            Error::malformed_pattern(field, err.to_string())
        }
    })
}

/// Converts `glob` into a regex matching the same texts.
///
/// The regex runs on DataFusion, which compiles it with the Rust `regex` crate, and on
/// PostgreSQL, so it uses only the syntax that both read the same way. The regex characters
/// (`.`, `+`, `^`, `$`, etc.) of the pattern are escaped so they match literally. The regex is
/// anchored at both ends (`^…$`), so the pattern must match the entire input string. It starts
/// with the `(?s)` flag, so `*`, `?` and a negated class match a newline too.
pub fn glob_to_regex(glob: &Glob) -> String {
    let mut regex = String::with_capacity(glob.as_str().len() * 2);
    regex.push_str("(?s)^");
    for part in glob.parts() {
        match part {
            GlobPart::Literal(text) => text.chars().for_each(|c| push_literal(&mut regex, c)),
            GlobPart::AnyString => regex.push_str(".*"),
            GlobPart::AnyChar => regex.push('.'),
            GlobPart::Digit => regex.push_str("[0-9]"),
            GlobPart::Class(class) => push_class(class, &mut regex),
        }
    }
    regex.push('$');
    regex
}

/// Writes `c` to `regex`, escaping it if it is a character with a special meaning in a regex.
fn push_literal(regex: &mut String, c: char) {
    if matches!(
        c,
        '.' | '+' | '^' | '$' | '(' | ')' | '{' | '}' | '|' | '\\'
    ) {
        regex.push('\\');
    }
    regex.push(c);
}

/// Writes `class` to `regex`.
fn push_class(class: &CharClass, regex: &mut String) {
    regex.push('[');
    if class.is_negated() {
        regex.push('^');
    }
    for member in class.members() {
        match member {
            ClassMember::Char(c) => push_class_member(regex, *c),
            ClassMember::Range(range) => {
                push_class_member(regex, *range.start());
                regex.push('-');
                push_class_member(regex, *range.end());
            }
        }
    }
    regex.push(']');
}

/// Writes `c` as a literal member of a character class, escaping special ones.
///
/// The characters escaped here differ from those of [`push_literal`]: these have a special
/// meaning inside a class, while the others are already treated as plain literals there.
fn push_class_member(regex: &mut String, c: char) {
    if matches!(c, '\\' | '[' | ']' | '^' | '-' | '&' | '~') {
        regex.push('\\');
    }
    regex.push(c);
}

#[cfg(test)]
mod tests {
    use regex::Regex;

    use super::*;

    /// Converts `pattern` into a regex, which must be valid.
    fn to_regex(pattern: &str) -> String {
        glob_to_regex(&pattern.parse().unwrap())
    }

    /// Helper macro to assert successful conversions.
    macro_rules! assert_translation {
        ($pattern:expr, $expected:expr) => {
            assert_eq!(to_regex($pattern), format!("(?s){}", $expected));
        };
    }

    // =========================================================================
    // 1. HAPPY PATHS (Standard Wildcard Translation)
    // =========================================================================

    #[test]
    fn test_exact_match_no_wildcards() {
        assert_translation!("hello", "^hello$");
    }

    #[test]
    fn test_asterisk_wildcard() {
        assert_translation!("file*.txt", "^file.*\\.txt$");
    }

    #[test]
    fn test_question_mark_wildcard() {
        assert_translation!("image?.jpg", "^image.\\.jpg$");
    }

    #[test]
    fn test_digit_wildcard() {
        assert_translation!("id_##", "^id_[0-9][0-9]$");
    }

    #[test]
    fn test_character_range_wildcard() {
        assert_translation!("log_[a-z].txt", "^log_[a-z]\\.txt$");
    }

    #[test]
    fn test_combined_wildcards() {
        assert_translation!("user_#_?_*.json", "^user_[0-9]_._.*\\.json$");
    }

    // =========================================================================
    // 2. EDGE CASES & ESCAPING
    // =========================================================================

    #[test]
    fn test_regex_meta_characters_are_escaped() {
        // Characters like ., +, $, ^ should be treated as literal strings
        assert_translation!("v1.0+build^$|", "^v1\\.0\\+build\\^\\$\\|$");
    }

    #[test]
    fn test_wildcards_inside_brackets_are_treated_as_literals() {
        // Wildcards inside a class are literal characters.
        assert_translation!("[%-*]", "^[%-*]$");
    }

    #[test]
    fn test_single_asterisk_wildcard() {
        assert_translation!("*", "^.*$");
    }

    /// The regexes rendered from the longest patterns, from every special character, inside and
    /// outside a class, and from random patterns compile: no character is left unescaped, and
    /// the size stays within the limits of the engine.
    #[test]
    fn test_rendered_regex_compiles() {
        let assert_compiles = |glob: &Glob| {
            let regex = glob_to_regex(glob);
            assert!(Regex::new(&regex).is_ok(), "{glob} -> {regex:?}");
        };

        let longest = |unit: &str| unit.repeat(MAX_MATCH_PATTERN_LENGTH / unit.len());
        for pattern in [
            longest("?"),
            longest("*a"),
            longest("#"),
            longest("[^a]"),
            longest("[\u{1}-\u{10FFFF}]"),
            r".+^$(){}|\]-&~".to_owned(),
            r"[]\[^&~.+$(){}|-]".to_owned(),
            "[^]-]\n[-^]".to_owned(),
        ] {
            assert_compiles(&pattern.parse().unwrap());
        }

        // Random patterns over the characters that matter to the syntax, from a fixed seed.
        // Some of them are invalid, such as an unclosed class, and are skipped.
        let alphabet: Vec<char> = "ab*?#[]^-\\.$&~(){}|+\n".chars().collect();
        let mut seed: u64 = 1;
        for _ in 0..5_000 {
            let mut pattern = String::new();
            for _ in 0..12 {
                seed = seed
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1_442_695_040_888_963_407);
                pattern.push(alphabet[(seed >> 33) as usize % alphabet.len()]);
            }
            if let Ok(glob) = pattern.parse() {
                assert_compiles(&glob);
            }
        }
    }

    // =========================================================================
    // 3. SANITIZATION & OPTIMIZATION
    // =========================================================================

    #[test]
    fn test_collapsing_consecutive_asterisks() {
        // Multiple consecutive asterisks should safely collapse down to a single '.*'
        assert_translation!("file*****.txt", "^file.*\\.txt$");
        assert_translation!("***a***b***", "^.*a.*b.*$");
    }

    // =========================================================================
    // 4. VALIDATION & SECURITY ERRORS
    // =========================================================================

    #[test]
    fn test_invalid_pattern_names_the_field() {
        let field_of = |pattern: &str| match parse_glob(pattern, "field".to_owned()) {
            Err(Error::OpError { field, err }) => (field, err),
            other => panic!("{pattern:?}: {other:?}"),
        };
        assert!(matches!(field_of(""), (f, crate::OpError::EmptyPattern) if f == "field"));
        assert!(parse_glob(&"a".repeat(MAX_MATCH_PATTERN_LENGTH), "field".to_owned()).is_ok());
        assert!(matches!(
            field_of(&"a".repeat(MAX_MATCH_PATTERN_LENGTH + 1)),
            (f, crate::OpError::PatternTooLong) if f == "field"
        ));
        for pattern in ["file_[z-a].txt", "[a", "a\0"] {
            assert!(
                matches!(
                    field_of(pattern),
                    (f, crate::OpError::MalformedPattern(_)) if f == "field"
                ),
                "{pattern:?}"
            );
        }
    }

    // =========================================================================
    // 5. CHARACTER CLASSES
    // =========================================================================

    /// Asserts that the class of `pattern` matches every character of `matching` and none of
    /// `other`.
    fn assert_class(pattern: &str, matching: &str, other: &str) {
        let regex = Regex::new(&to_regex(pattern)).unwrap();
        for c in matching.chars() {
            assert!(regex.is_match(&c.to_string()), "{pattern} should match {c}");
        }
        for c in other.chars() {
            assert!(
                !regex.is_match(&c.to_string()),
                "{pattern} should not match {c}"
            );
        }
    }

    #[test]
    fn test_range_of_one_character() {
        assert_translation!("[0-0]", "^[0-0]$");
        assert_class("[0-0]", "0", "1");
    }

    #[test]
    fn test_negated_class() {
        assert_translation!("[^0-9]", "^[^0-9]$");
        assert_class("[^0-9]", "a_", "05");
    }

    #[test]
    fn test_wildcards_in_class_are_literal() {
        assert_translation!("[?#*]", "^[?#*]$");
        assert_class("[?#*]", "?#*", "a5");
    }

    #[test]
    fn test_bracket_and_dash_at_the_edges_are_literal() {
        assert_translation!("[]-]", r"^[\]\-]$");
        assert_class("[]-]", "]-", "a");
        assert_translation!("[^]a]", r"^[^\]a]$");
        assert_class("[^]a]", "b", "]a");
        assert_translation!("[-a]", r"^[\-a]$");
        assert_class("[-a]", "-a", "b");
    }

    #[test]
    fn test_special_characters_in_class_are_escaped() {
        assert_translation!(r"[\[^&~]", r"^[\\\[\^\&\~]$");
        assert_class(r"[\[^&~]", r"\[^&~", "a");
    }

    #[test]
    fn test_engine_specific_class_syntax_is_literal() {
        // A backslash escape, a Rust set operation and a POSIX class name are plain
        // characters.
        assert_class(r"[\d]", r"\d", "5");
        assert_class("[a&&b]", "a&b", "c");
        assert_class("[a~~b]", "a~b", "c");
        // `[[:alpha:]]` is the class `[[:alpha:]` followed by a literal `]`.
        assert_class("[[:alpha:]]", "", "a]");
        assert!(Regex::new(&to_regex("[[:alpha:]]")).unwrap().is_match("a]"));
    }

    #[test]
    fn test_wildcards_match_a_newline() {
        for (pattern, text) in [
            ("a*b", "a\nb"),
            ("a?b", "a\nb"),
            ("a[^x]b", "a\nb"),
            ("a\nb", "a\nb"),
        ] {
            assert!(
                Regex::new(&to_regex(pattern)).unwrap().is_match(text),
                "{pattern:?} should match {text:?}"
            );
        }
        assert!(!Regex::new(&to_regex("a#b")).unwrap().is_match("a\nb"));
    }

    #[test]
    fn test_escaped_range_ends() {
        assert_translation!(r"[!-#]", r"^[!-#]$");
        assert_translation!(r"[[-^]", r"^[\[-\^]$");
        assert_class(r"[[-^]", r"[\]^", "a_");
    }
}
