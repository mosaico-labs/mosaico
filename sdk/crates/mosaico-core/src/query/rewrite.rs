//! Rewrites the conditions of a query in the form that the server compares: normalized names of
//! sequences and topics, and integer timestamps.

use std::iter::Peekable;
use std::str::Chars;

use super::filter::{Condition, Operand, Operator, QueryValue};
use crate::locator::topic_name;

pub(crate) fn topic_names(condition: &mut Condition) {
    match (condition.op, &mut condition.operand) {
        (Operator::Eq | Operator::Neq, Operand::One(QueryValue::Text(name))) => {
            *name = topic_name(name);
        }
        (Operator::In, Operand::One(QueryValue::TextArray(names))) => {
            for name in names.iter_mut() {
                *name = topic_name(name);
            }
        }
        (Operator::Match, Operand::One(QueryValue::Text(pattern))) if needs_slash(pattern) => {
            pattern.insert(0, '/');
        }
        _ => {}
    }
}

pub(crate) fn sequence_names(condition: &mut Condition) {
    match (condition.op, &mut condition.operand) {
        (Operator::Eq | Operator::Neq, Operand::One(QueryValue::Text(name))) => {
            *name = name.trim_matches('/').to_owned();
        }
        (Operator::In, Operand::One(QueryValue::TextArray(names))) => {
            for name in names.iter_mut() {
                *name = name.trim_matches('/').to_owned();
            }
        }
        (Operator::Match, Operand::One(QueryValue::Text(pattern))) => {
            *pattern = sequence_pattern(pattern).to_owned();
        }
        _ => {}
    }
}

pub(crate) fn sequence_pattern(pattern: &str) -> &str {
    match pattern.trim_start_matches('/') {
        "" => pattern,
        trimmed => trimmed,
    }
}

pub(crate) fn needs_slash(pattern: &str) -> bool {
    let mut chars = pattern.chars();
    match chars.next() {
        None | Some('/' | '*' | '?') => false,
        Some('[') => class_excludes_slash(chars.peekable()),
        Some(_) => true,
    }
}

fn class_excludes_slash(mut chars: Peekable<Chars<'_>>) -> bool {
    let negated = chars.next_if_eq(&'^').is_some();
    class_has_slash(chars).is_some_and(|has| has == negated)
}

fn class_has_slash(mut chars: Peekable<Chars<'_>>) -> Option<bool> {
    if matches!(chars.peek(), None | Some(']')) {
        return None;
    }
    let mut previous = None;
    while let Some(c) = chars.next() {
        match c {
            ']' => return Some(false),
            '/' => return Some(true),
            '\\' | '[' => return None,
            '-' => {
                if let (Some(low), Some(&high)) = (previous, chars.peek())
                    && high != ']'
                {
                    if matches!(high, '\\' | '[') {
                        return None;
                    }
                    chars.next();
                    if low <= '/' && '/' <= high {
                        return Some(true);
                    }
                    previous = None;
                    continue;
                }
            }
            _ => {}
        }
        previous = Some(c);
    }
    None
}

pub(crate) fn strict_integer(condition: &mut Condition) {
    let Operand::One(QueryValue::Integer(v)) = condition.operand else {
        return;
    };
    match condition.op {
        Operator::Gt if v < i64::MAX => *condition = Condition::geq(v + 1),
        Operator::Lt if v > i64::MIN => *condition = Condition::leq(v - 1),
        _ => {}
    }
}

#[allow(
    clippy::cast_possible_truncation,
    reason = "the value is a whole number inside the range of i64"
)]
fn float_integer(value: f64) -> Option<i64> {
    let range = -9_223_372_036_854_775_808.0..9_223_372_036_854_775_808.0;
    (value.fract() == 0.0 && range.contains(&value)).then_some(value as i64)
}

pub(crate) fn integral_timestamp(condition: &mut Condition) {
    match &mut condition.operand {
        Operand::One(value) => match value {
            QueryValue::Float(f) => {
                if let Some(integer) = float_integer(*f) {
                    *value = QueryValue::Integer(integer);
                }
            }
            QueryValue::FloatArray(values) => {
                let integers: Option<Vec<i64>> = values.iter().map(|f| float_integer(*f)).collect();
                if let Some(integers) = integers {
                    *value = QueryValue::IntegerArray(integers);
                }
            }
            _ => {}
        },
        Operand::None => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strict_int() {
        let mut gt = Condition::gt(1_700_000_000_000_000_000_i64);
        strict_integer(&mut gt);
        assert_eq!(gt, Condition::geq(1_700_000_000_000_000_001_i64));
        let mut lt = Condition::lt(-5);
        strict_integer(&mut lt);
        assert_eq!(lt, Condition::leq(-6));
        for kept in [
            Condition::gt(i64::MAX),
            Condition::lt(i64::MIN),
            Condition::gt(1.5),
            Condition::geq(3),
            Condition::neq(3),
        ] {
            let mut condition = kept.clone();
            strict_integer(&mut condition);
            assert_eq!(condition, kept);
        }
    }

    #[test]
    fn integral_float() {
        let mut eq = Condition::eq(1.7e18);
        integral_timestamp(&mut eq);
        assert_eq!(eq, Condition::eq(1_700_000_000_000_000_000_i64));
        let mut between = Condition::between(1.0e18, 2.0e18);
        integral_timestamp(&mut between);
        assert_eq!(
            between,
            Condition::between(1_000_000_000_000_000_000_i64, 2_000_000_000_000_000_000_i64)
        );
        let mut list = Condition::in_([1.0, 2.0]);
        integral_timestamp(&mut list);
        assert_eq!(list, Condition::in_([1_i64, 2]));
        for kept in [
            Condition::eq(1.5),
            Condition::eq(f64::NAN),
            Condition::eq(f64::INFINITY),
            Condition::eq(9.3e18),
            Condition::in_([1.0, 2.5]),
            Condition::between(1.0, 2.5),
        ] {
            let mut condition = kept.clone();
            integral_timestamp(&mut condition);
            assert_eq!(format!("{condition:?}"), format!("{kept:?}"));
        }
        let mut lowest = Condition::eq(-9_223_372_036_854_775_808.0);
        integral_timestamp(&mut lowest);
        assert_eq!(lowest, Condition::eq(i64::MIN));
    }

    #[test]
    fn topic_name_forms() {
        for (raw, expected) in [
            ("chassis/imu", "/chassis/imu"),
            ("/chassis/imu", "/chassis/imu"),
            ("//chassis/imu/", "/chassis/imu"),
        ] {
            let mut condition = Condition::eq(raw);
            topic_names(&mut condition);
            assert_eq!(condition, Condition::eq(expected));
            let mut condition = Condition::neq(raw);
            topic_names(&mut condition);
            assert_eq!(condition, Condition::neq(expected));
        }
        let mut list = Condition::in_(["a", "/b"]);
        topic_names(&mut list);
        assert_eq!(list, Condition::in_(["/a", "/b"]));
    }

    #[test]
    fn match_prefix() {
        for (raw, expected) in [
            ("chassis/*", "/chassis/*"),
            ("c*", "/c*"),
            ("#*", "/#*"),
            ("_x", "/_x"),
            ("[ab]mu", "/[ab]mu"),
            ("[a-z]*", "/[a-z]*"),
            ("[!x]mu", "/[!x]mu"),
            ("/chassis/*", "/chassis/*"),
            ("*imu", "*imu"),
            ("?chassis/imu", "?chassis/imu"),
            ("[/]chassis", "[/]chassis"),
            ("[^x]chassis", "[^x]chassis"),
            ("[!-0]x", "[!-0]x"),
            ("[]a]x", "[]a]x"),
            ("[\\w]x", "[\\w]x"),
            ("[[:alpha:]]x", "[[:alpha:]]x"),
            ("[ab", "[ab"),
            ("[?-\\]/]x", "[?-\\]/]x"),
            ("[a-[]x", "[a-[]x"),
            ("[^/_]*", "/[^/_]*"),
            ("[^_/]*", "/[^_/]*"),
            ("[^!-/]x", "/[^!-/]x"),
            ("[^/-0]x", "/[^/-0]x"),
            ("[^-/]x", "/[^-/]x"),
            ("[^_]*", "[^_]*"),
            ("[^0-9]x", "[^0-9]x"),
            ("[^]/]x", "[^]/]x"),
            ("[^\\/]x", "[^\\/]x"),
            ("[^a-\\]/]x", "[^a-\\]/]x"),
            ("[^", "[^"),
        ] {
            let mut condition = Condition::match_(raw);
            topic_names(&mut condition);
            assert_eq!(condition, Condition::match_(expected), "{raw}");
        }
    }

    #[test]
    fn pattern_sent_forms() {
        assert_eq!(sequence_pattern("//run_*"), "run_*");
        assert_eq!(sequence_pattern("//"), "//");
        assert!(needs_slash(&"a".repeat(300)));
        assert!(!needs_slash(""));
    }

    #[test]
    fn sequence_name_forms() {
        let mut eq = Condition::eq("/r2b_galileo/");
        sequence_names(&mut eq);
        assert_eq!(eq, Condition::eq("r2b_galileo"));
        let mut list = Condition::in_(["/a", "b"]);
        sequence_names(&mut list);
        assert_eq!(list, Condition::in_(["a", "b"]));
        let mut pattern = Condition::match_("/r2b_*");
        sequence_names(&mut pattern);
        assert_eq!(pattern, Condition::match_("r2b_*"));
        let mut slash = Condition::match_("/");
        sequence_names(&mut slash);
        assert_eq!(slash, Condition::match_("/"));
    }
}
