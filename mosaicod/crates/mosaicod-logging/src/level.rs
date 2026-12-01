use clap::ValueEnum;

/// How many details we write to the logs.
#[derive(Debug, Copy, Clone, PartialEq, Eq, ValueEnum)]
pub enum LogLevel {
    /// Only warnings and errors.
    Warning,
    /// Warnings, errors and the main events, like a new connection.
    Info,
    /// Every log, useful to understand a problem.
    Debug,
}

impl std::str::FromStr for LogLevel {
    type Err = String;

    /// Reads a level, ignoring case, like `info` or `INFO`.
    ///
    /// # Errors
    ///
    /// Returns a message listing the valid levels when `s` is none of them.
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        <Self as ValueEnum>::from_str(s, true)
    }
}

/// How we write the logs.
#[derive(Debug, Copy, Clone, PartialEq, Eq, ValueEnum)]
pub enum LogFormat {
    /// One JSON object per line, for programs that read the logs.
    Json,
    /// Text with colors, for people reading a terminal.
    Pretty,
    /// Text without colors.
    Plain,
}

impl std::str::FromStr for LogFormat {
    type Err = String;

    /// Reads a format, ignoring case, like `json` or `JSON`.
    ///
    /// # Errors
    ///
    /// Returns a message listing the valid formats when `s` is none of them.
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
