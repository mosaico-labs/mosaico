use clap::ValueEnum;

/// The amount of detail written to the logs.
#[derive(Debug, Copy, Clone, PartialEq, Eq, ValueEnum)]
pub enum LogLevel {
    /// Only warnings and errors.
    Warning,
    /// Warnings, errors and important events, such as a new connection.
    Info,
    /// All logs. Useful when troubleshooting a problem.
    Debug,
}

impl std::str::FromStr for LogLevel {
    type Err = String;

    /// Parses a level, ignoring case, so `info` and `INFO` are the same.
    ///
    /// # Errors
    ///
    /// Returns a message listing the valid levels if `s` doesn't match any of them.
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        <Self as ValueEnum>::from_str(s, true)
    }
}

/// The format in which logs are written.
#[derive(Debug, Copy, Clone, PartialEq, Eq, ValueEnum)]
pub enum LogFormat {
    /// One JSON object per line, for tools that process the logs.
    Json,
    /// Colored text, for reading in a terminal.
    Pretty,
    /// Text without colors.
    Plain,
}

impl std::str::FromStr for LogFormat {
    type Err = String;

    /// Parses a format, ignoring case, so `json` and `JSON` are the same.
    ///
    /// # Errors
    ///
    /// Returns a message listing the valid formats if `s` doesn't match any of them.
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        <Self as ValueEnum>::from_str(s, true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn level_and_format_parse_ignoring_case() {
        assert_eq!("INFO".parse::<LogLevel>(), Ok(LogLevel::Info));
        assert_eq!("Json".parse::<LogFormat>(), Ok(LogFormat::Json));
        assert!("verbose".parse::<LogLevel>().is_err());
    }
}
