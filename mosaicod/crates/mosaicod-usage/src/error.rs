use opentelemetry_otlp::ExporterBuildError;

#[derive(Debug)]
pub enum Error {
    HttpClient(reqwest::Error),
    Exporter(ExporterBuildError),
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::HttpClient(e) => write!(f, "unable to build the HTTP client: {e}"),
            Self::Exporter(e) => write!(f, "unable to build the exporter: {e}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::HttpClient(e) => Some(e),
            Self::Exporter(e) => Some(e),
        }
    }
}

impl From<reqwest::Error> for Error {
    fn from(value: reqwest::Error) -> Self {
        Self::HttpClient(value)
    }
}

impl From<ExporterBuildError> for Error {
    fn from(value: ExporterBuildError) -> Self {
        Self::Exporter(value)
    }
}
