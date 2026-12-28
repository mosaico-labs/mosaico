//! Globbing to Regex conversion methods.

use std::iter::Peekable;
use std::str::Chars;

use regex::Regex;

const MAX_REGEX_PATTERN_LENGTH: usize = 256;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("regex empty pattern")]
    EmptyPattern,
    #[error("regex pattern too long. Max is {}", MAX_REGEX_PATTERN_LENGTH)]
    PatternTooLong,
    #[error("regex parsing error: {0}")]
    MalformedPattern(#[from] regex::Error),
    #[error("character class opened with `[` is never closed with `]`")]
    UnclosedClass,
    #[error("character class range `{0}-{1}` ends before it starts")]
    InvalidRange(char, char),
    #[error("pattern contains the NUL character")]
    NulCharacter,
}

/// Converts a wildcard/glob pattern into an anchored [`Regex`].
///
/// Supported wildcards:
/// - `*`  — zero or more of any character (`.*`)
/// - `?`  — exactly one of any character (`.`)
/// - `#`  — exactly one digit (`[0-9]`)
/// - `[…]` — exactly one of the characters of the class, see below
///
/// All regex meta-characters (`.`, `+`, `^`, `$`, etc.) are escaped so they
/// match literally. The resulting regex is anchored at both ends (`^…$`), so
/// the pattern must match the entire input string. It starts with the `(?s)` flag, so `*`,
/// `?` and a negated class match a newline too, the same way on every engine that runs it.
///
/// A class lists characters (`[abc]`) and ranges (`[a-z0-9]`), and a leading `^` negates it
/// (`[^0-9]`, any character but a digit). Any other character in a class is literal, wildcards
/// and backslashes included: `[?]` matches a question mark, and `[\d]` a backslash or a `d`. A
/// `]` right after the opening `[` or `[^` is literal, and so is a `-` at either end: `[]-]`
/// matches `]` or `-`.
///
/// # Errors
///
/// Returns [`Error::EmptyPattern`] for an empty input, [`Error::PatternTooLong`] when the
/// pattern exceeds `MAX_REGEX_PATTERN_LENGTH`, [`Error::UnclosedClass`] for a `[` without its
/// `]`, [`Error::InvalidRange`] for a range whose end comes before its start, such as `z-a`,
/// [`Error::NulCharacter`] for a pattern holding the NUL character (`\0`), which some engines
/// can't handle, and [`Error::MalformedPattern`] if the resulting regex can't be compiled.
pub fn wildcard_to_posix_regex(pattern: &str) -> Result<Regex, Error> {
    if pattern.is_empty() {
        return Err(Error::EmptyPattern);
    }

    if pattern.len() > MAX_REGEX_PATTERN_LENGTH {
        return Err(Error::PatternTooLong);
    }

    if pattern.contains('\0') {
        return Err(Error::NulCharacter);
    }

    let mut regex = String::with_capacity(pattern.len() * 2);

    // Let `.` match a newline, then anchor the match to the start of the string
    regex.push_str("(?s)^");

    let mut chars = pattern.chars().peekable();

    while let Some(c) = chars.next() {
        match c {
            // '*' matches zero or more of any character
            '*' => {
                // Only push ".*" if the regex doesn't already end with ".*"
                if !regex.ends_with(".*") {
                    regex.push_str(".*");
                }
            }

            // '?' matches exactly one of any character
            '?' => regex.push('.'),

            // '#' matches any single digit
            '#' => regex.push_str("[0-9]"),

            '[' => push_class(&mut chars, &mut regex)?,

            // Escape standard regex characters so they are treated as literals
            '.' | '+' | '^' | '$' | '(' | ')' | '{' | '}' | '|' | '\\' => {
                regex.push('\\');
                regex.push(c);
            }

            // All other characters are treated as normal literals
            _ => regex.push(c),
        }
    }

    // Anchor the match to the end of the string
    regex.push('$');

    Ok(Regex::new(&regex)?)
}

/// Reads a character class from `chars`, which follow its opening `[`, and writes it to
/// `regex`.
///
/// The members are written escaped when they could mean something else to some engine:
/// `\`, `[` and `]` everywhere, `^` at the start, `-` between members, and `&` and `~`,
/// which Rust doubles into set operations.
fn push_class(chars: &mut Peekable<Chars>, regex: &mut String) -> Result<(), Error> {
    regex.push('[');
    if chars.next_if_eq(&'^').is_some() {
        regex.push('^');
    }

    let mut first = true;
    loop {
        let start = match chars.next() {
            None => return Err(Error::UnclosedClass),
            Some(']') if !first => break,
            Some(c) => c,
        };
        first = false;

        // A `-` followed by `]` is the last member, not a range.
        let mut lookahead = chars.clone();
        let end = match (lookahead.next(), lookahead.next()) {
            (Some('-'), Some(end)) if end != ']' => Some(end),
            _ => None,
        };

        push_class_member(regex, start);
        if let Some(end) = end {
            if end < start {
                return Err(Error::InvalidRange(start, end));
            }
            chars.next();
            chars.next();
            regex.push('-');
            push_class_member(regex, end);
        }
    }

    regex.push(']');
    Ok(())
}

/// Writes `c` as a literal member of a character class.
fn push_class_member(regex: &mut String, c: char) {
    if matches!(c, '\\' | '[' | ']' | '^' | '-' | '&' | '~') {
        regex.push('\\');
    }
    regex.push(c);
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Helper macro to assert successful conversions.
    macro_rules! assert_translation {
        ($pattern:expr, $expected:expr) => {
            assert_eq!(
                wildcard_to_posix_regex($pattern).unwrap().to_string(),
                format!("(?s){}", $expected)
            );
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
        // Inside brackets, our logic passes them through as literals
        assert_translation!("[%-*]", "^[%-*]$");
    }

    #[test]
    fn test_single_asterisk_wildcard() {
        assert_translation!("*", "^.*$");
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
    fn test_pattern_byte_limit_is_inclusive() {
        let mut pattern = "é".repeat(MAX_REGEX_PATTERN_LENGTH / 2);
        assert_translation!(&pattern, format!("^{pattern}$"));
        pattern.push('a');
        assert!(matches!(
            wildcard_to_posix_regex(&pattern),
            Err(Error::PatternTooLong)
        ));
    }

    #[test]
    fn test_empty_pattern_error() {
        assert!(matches!(
            wildcard_to_posix_regex(""),
            Err(Error::EmptyPattern)
        ));
    }

    #[test]
    fn test_nul_character_is_rejected() {
        for pattern in ["a\0", "\0", "[\0]", "a*\0*"] {
            assert!(
                matches!(wildcard_to_posix_regex(pattern), Err(Error::NulCharacter)),
                "pattern {pattern:?}"
            );
        }
    }

    #[test]
    fn test_malformed_bracket_range_validation() {
        assert!(matches!(
            wildcard_to_posix_regex("file_[z-a].txt"),
            Err(Error::InvalidRange('z', 'a'))
        ));
    }

    #[test]
    fn test_malformed_bracket_range_validation_2() {
        // `*` comes before `a` in ASCII order.
        assert!(matches!(
            wildcard_to_posix_regex("[a-*z]"),
            Err(Error::InvalidRange('a', '*'))
        ));
    }

    #[test]
    fn test_unclosed_brackets_are_rejected() {
        for pattern in ["log_[a-z", "[", "[]", "[^]", "[^"] {
            assert!(
                matches!(wildcard_to_posix_regex(pattern), Err(Error::UnclosedClass)),
                "pattern {pattern}"
            );
        }
    }

    // =========================================================================
    // 5. CHARACTER CLASSES
    // =========================================================================

    /// Asserts that the class of `pattern` matches every character of `matching` and none of
    /// `other`.
    fn assert_class(pattern: &str, matching: &str, other: &str) {
        let regex = wildcard_to_posix_regex(pattern).unwrap();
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
        assert!(
            wildcard_to_posix_regex("[[:alpha:]]")
                .unwrap()
                .is_match("a]")
        );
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
                wildcard_to_posix_regex(pattern).unwrap().is_match(text),
                "{pattern:?} should match {text:?}"
            );
        }
        assert!(!wildcard_to_posix_regex("a#b").unwrap().is_match("a\nb"));
    }

    #[test]
    fn test_escaped_range_ends() {
        assert_translation!(r"[!-#]", r"^[!-#]$");
        assert_translation!(r"[[-^]", r"^[\[-\^]$");
        assert_class(r"[[-^]", r"[\]^", "a_");
    }
}
