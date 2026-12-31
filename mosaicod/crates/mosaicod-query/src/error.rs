use mosaicod_core as core;

/// Errors raised while evaluating a time series query.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The query filter could not be decoded, validated or applied.
    #[error(transparent)]
    Filter(#[from] mosaicod_query_model::Error),

    #[error("datafusion backend error")]
    DataFusion(#[from] datafusion::error::DataFusionError),

    #[error("bad path")]
    BadPath(#[from] url::ParseError),

    #[error("store error")]
    StoreError(#[from] mosaicod_store::Error),

    #[error("retrieved null min or max timestamp")]
    NullMinMaxTimestamps,
}

impl core::error::PublicError for Error {
    fn error(&self) -> core::Error {
        match self {
            Self::Filter(e) => e.error(),
            Self::StoreError(e) => e.error(),
            Self::DataFusion(_) | Self::BadPath(_) | Self::NullMinMaxTimestamps => {
                core::Error::internal(Some("query engine failed".to_owned()))
            }
        }
    }
}
