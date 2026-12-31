use std::fmt;
use std::iter::Peekable;
use std::ops::RangeInclusive;
use std::str::{Chars, FromStr};

/// Errors found while parsing a [`Glob`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum GlobError {
    #[error("empty pattern")]
    Empty,
    #[error("character class opened with `[` is never closed with `]`")]
    UnclosedClass,
    #[error("character class range `{0}-{1}` ends before it starts")]
    InvalidRange(char, char),
    #[error("pattern contains the NUL character")]
    NulCharacter,
}

/// A pattern of the `match` operator, parsed and checked.
///
/// The pattern must match the whole text. It is made of:
/// - `*`: any sequence of characters, the empty one included;
/// - `?`: exactly one character;
/// - `#`: exactly one digit, from `0` to `9`;
/// - `[…]`: exactly one of the characters of the class, see below;
/// - any other character, which matches itself.
///
/// A class lists characters (`[abc]`) and ranges (`[a-z0-9]`), and a leading `^` negates it
/// (`[^0-9]`, any character but a digit). Any other character in a class is literal, wildcards
/// and backslashes included: `[?]` matches a question mark, and `[\d]` a backslash or a `d`. A
/// `]` right after the opening `[` or `[^` is literal, and so is a `-` at either end: `[]-]`
/// matches `]` or `-`.
///
/// A `Glob` is built only by parsing a pattern, with [`str::parse`]. Parsing joins consecutive
/// characters matching themselves into one [`GlobPart::Literal`], and consecutive `*` into one
/// [`GlobPart::AnyString`]: `**` and `*` give the same parts. Each backend writes its
/// [`parts`](Self::parts) in its own syntax, such as a regex.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Glob {
    /// The raw input pattern.
    pattern: String,
    /// The parts parsed from `pattern`.
    parts: Vec<GlobPart>,
}

/// A part of a [`Glob`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GlobPart {
    /// Characters matching themselves.
    Literal(String),
    /// `*`: any sequence of characters, the empty one included.
    AnyString,
    /// `?`: exactly one character.
    AnyChar,
    /// `#`: exactly one digit, from `0` to `9`.
    Digit,
    /// `[…]`: exactly one character of the class.
    Class(CharClass),
}

/// The character class of a [`Glob`], `[…]`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CharClass {
    /// Whether the class starts with `^`.
    negated: bool,
    /// The characters and ranges listed in the class, never empty.
    members: Vec<ClassMember>,
}

/// A member of a [`CharClass`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClassMember {
    /// A single character, such as `a` in `[abc]`.
    Char(char),
    /// A range of characters, both ends included, such as `a-z`.
    Range(RangeInclusive<char>),
}

impl CharClass {
    /// Returns whether the class matches the characters outside its members instead.
    pub fn is_negated(&self) -> bool {
        self.negated
    }

    /// Returns the members of the class, in order, never empty.
    pub fn members(&self) -> &[ClassMember] {
        &self.members
    }
}

impl Glob {
    /// Returns the pattern as written.
    pub fn as_str(&self) -> &str {
        &self.pattern
    }

    /// Returns the parts of the pattern, in order.
    pub fn parts(&self) -> &[GlobPart] {
        &self.parts
    }
}

impl FromStr for Glob {
    type Err = GlobError;

    /// Parses a pattern.
    ///
    /// # Errors
    ///
    /// Returns [`GlobError::Empty`] for an empty pattern, [`GlobError::NulCharacter`] for a
    /// pattern holding the NUL character (`\0`), which some engines can't handle,
    /// [`GlobError::UnclosedClass`] for a `[` without its `]`, and [`GlobError::InvalidRange`] for
    /// a range whose end comes before its start, such as `z-a`.
    fn from_str(pattern: &str) -> Result<Self, GlobError> {
        if pattern.is_empty() {
            return Err(GlobError::Empty);
        }
        if pattern.contains('\0') {
            return Err(GlobError::NulCharacter);
        }

        let mut parts = Vec::new();
        let mut chars = pattern.chars().peekable();
        while let Some(c) = chars.next() {
            let part = match c {
                '*' if parts.last() == Some(&GlobPart::AnyString) => continue,
                '*' => GlobPart::AnyString,
                '?' => GlobPart::AnyChar,
                '#' => GlobPart::Digit,
                '[' => GlobPart::Class(parse_class(&mut chars)?),
                c => {
                    if let Some(GlobPart::Literal(literal)) = parts.last_mut() {
                        literal.push(c);
                        continue;
                    }
                    GlobPart::Literal(c.to_string())
                }
            };
            parts.push(part);
        }

        Ok(Self {
            pattern: pattern.to_owned(),
            parts,
        })
    }
}

impl fmt::Display for Glob {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.pattern)
    }
}

/// Reads a character class from `chars`, which follow its opening `[`.
fn parse_class(chars: &mut Peekable<Chars>) -> Result<CharClass, GlobError> {
    let negated = chars.next_if_eq(&'^').is_some();
    let mut members = Vec::new();
    loop {
        let start = match chars.next() {
            None => return Err(GlobError::UnclosedClass),
            Some(']') if !members.is_empty() => break,
            Some(c) => c,
        };

        // A `-` followed by `]` is the last member, not a range.
        let mut lookahead = chars.clone();
        let member = match (lookahead.next(), lookahead.next()) {
            (Some('-'), Some(end)) if end != ']' => {
                if end < start {
                    return Err(GlobError::InvalidRange(start, end));
                }
                chars.next();
                chars.next();
                ClassMember::Range(start..=end)
            }
            _ => ClassMember::Char(start),
        };
        members.push(member);
    }
    Ok(CharClass { negated, members })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parts(pattern: &str) -> Vec<GlobPart> {
        pattern.parse::<Glob>().unwrap().parts
    }

    fn literal(text: &str) -> GlobPart {
        GlobPart::Literal(text.to_owned())
    }

    fn class(negated: bool, members: &[ClassMember]) -> GlobPart {
        GlobPart::Class(CharClass {
            negated,
            members: members.to_vec(),
        })
    }

    #[test]
    fn wildcards_and_literals() {
        assert_eq!(parts("hello"), [literal("hello")]);
        assert_eq!(
            parts("user_#_?_*.json"),
            [
                literal("user_"),
                GlobPart::Digit,
                literal("_"),
                GlobPart::AnyChar,
                literal("_"),
                GlobPart::AnyString,
                literal(".json"),
            ]
        );
        // Characters special to other syntaxes are plain literals.
        assert_eq!(parts(r"v1.0+b^$|\]"), [literal(r"v1.0+b^$|\]")]);
    }

    #[test]
    fn consecutive_asterisks_are_one_part() {
        assert_eq!(
            parts("***a**b*"),
            [
                GlobPart::AnyString,
                literal("a"),
                GlobPart::AnyString,
                literal("b"),
                GlobPart::AnyString,
            ]
        );
        assert_eq!(
            parts("*?*"),
            [GlobPart::AnyString, GlobPart::AnyChar, GlobPart::AnyString]
        );
    }

    #[test]
    fn classes() {
        use ClassMember::{Char, Range};

        assert_eq!(
            parts("[a-z0]"),
            [class(false, &[Range('a'..='z'), Char('0')])]
        );
        assert_eq!(
            parts("[^0-9_]"),
            [class(true, &[Range('0'..='9'), Char('_')])]
        );
        // A range is kept as written, even when it holds one character.
        assert_eq!(parts("[0-0]"), [class(false, &[Range('0'..='0')])]);
        // Wildcards and backslashes are literal in a class.
        assert_eq!(
            parts(r"[?#*\]"),
            [class(false, &[Char('?'), Char('#'), Char('*'), Char('\\')])]
        );
        // A `]` right after `[` or `[^` and a `-` at either end are literal.
        assert_eq!(parts("[]-]"), [class(false, &[Char(']'), Char('-')])]);
        assert_eq!(parts("[^]a]"), [class(true, &[Char(']'), Char('a')])]);
        assert_eq!(parts("[-a]"), [class(false, &[Char('-'), Char('a')])]);
        // `[[:alpha:]]` is the class `[[:alpha:]` followed by a literal `]`.
        assert_eq!(
            parts("[[:alpha:]]"),
            [
                class(false, &"[:alpha:".chars().map(Char).collect::<Vec<_>>()),
                literal("]"),
            ]
        );
    }

    #[test]
    fn invalid_patterns() {
        assert_eq!("".parse::<Glob>(), Err(GlobError::Empty));
        for pattern in ["log_[a-z", "[", "[]", "[^]", "[^"] {
            assert_eq!(
                pattern.parse::<Glob>(),
                Err(GlobError::UnclosedClass),
                "{pattern}"
            );
        }
        for pattern in ["a\0", "\0", "[\0]", "a*\0*"] {
            assert_eq!(
                pattern.parse::<Glob>(),
                Err(GlobError::NulCharacter),
                "{pattern:?}"
            );
        }
        assert_eq!(
            "file_[z-a].txt".parse::<Glob>(),
            Err(GlobError::InvalidRange('z', 'a'))
        );
        // `*` comes before `a`.
        assert_eq!(
            "[a-*z]".parse::<Glob>(),
            Err(GlobError::InvalidRange('a', '*'))
        );
    }

    #[test]
    fn long_patterns() {
        let pattern = "a".repeat(10_000);
        assert_eq!(
            pattern.parse::<Glob>().unwrap().parts(),
            [GlobPart::Literal(pattern)]
        );
    }

    #[test]
    fn displays_the_pattern() {
        let glob = "a**[b-c]".parse::<Glob>().unwrap();
        assert_eq!(glob.as_str(), "a**[b-c]");
        assert_eq!(glob.to_string(), "a**[b-c]");
    }
}
