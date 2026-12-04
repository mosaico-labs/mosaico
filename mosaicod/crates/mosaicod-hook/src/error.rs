/// The worker couldn't be started.
#[derive(Debug, thiserror::Error)]
#[error("cannot build the hook HTTP client: {0}")]
pub struct Error(#[from] reqwest::Error);

impl mosaicod_core::error::PublicError for Error {
    fn error(&self) -> mosaicod_core::Error {
        mosaicod_core::Error::internal(Some(self.to_string()))
    }
}
