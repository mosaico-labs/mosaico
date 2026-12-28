//! This module provides the [`Store`], the application's core client for interacting
//! with S3-compatible object storage services providing
//! essential CRUD (Create, Read, Update, Delete) methods for byte-level data access.

use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use datafusion::execution::object_store::{DefaultObjectStoreRegistry, ObjectStoreRegistry};
use futures::stream::{StreamExt, TryStreamExt};
use mosaicod_core::constants;
use mosaicod_core::error::with_sources;
use mosaicod_core::traits;
use object_store::{
    BackoffConfig, ClientOptions, ObjectStore, ObjectStoreExt, PutPayload, RetryConfig,
    aws::AmazonS3Builder,
    client::{
        HttpClient, HttpConnector, HttpError, HttpRequest, HttpResponse, HttpService,
        ReqwestConnector,
    },
    local::LocalFileSystem,
};
use thiserror::Error;
use tracing::trace;
use url::Url;

use crate::trace::TracedStore;

/// Longest wait between two requests of the connectivity check while the object store
/// answers with an error that may go away, such as `503 Service Unavailable`.
const CONNECTIVITY_CHECK_MAX_BACKOFF: Duration = Duration::from_secs(1);

#[derive(Error, Debug)]
pub enum Error {
    #[error("storage backend error")]
    BackendError(#[from] object_store::Error),
    #[error("missing {0}: access key and secret key must be set together")]
    MissingCredentials(String),
    #[error("the provided bucket `{0}` is not valid")]
    InvalidBucket(String),
    #[error("the provided region `{0}` is not valid")]
    InvalidRegion(String),
    #[error("the provided access key is not valid")]
    InvalidAccessKey,
    #[error("the provided secret key is not valid")]
    InvalidSecretKey,
    #[error("the provided endpoint `{0}` is not valid")]
    InvalidEndpoint(String),
    #[error("unable to create directory `{0}`: {1}")]
    DirCreationFailed(String, std::io::Error),
    #[error("connection to storage backend timed out after {timeout:?}{}", failure_suffix(.last_failure.as_deref()))]
    ConnectionTimeout {
        timeout: Duration,
        /// Why the last request of the check failed, such as a refused connection or a
        /// `503 Service Unavailable` answer. `None` when no request failed.
        last_failure: Option<String>,
    },
    #[error("connectivity check failed: {0}")]
    ConnectivityCheckFailed(object_store::Error),
    #[error("unsupported last modification time: {0}")]
    UnsupportedLastModified(jiff::Error),
}

impl Error {
    /// Whether checking the connectivity again later may succeed.
    ///
    /// Returns `true` when the check timed out or its request got no answer, such as an
    /// unreachable endpoint. Returns `false` when the object store answered with an error,
    /// such as for wrong credentials or a missing bucket, and for every other error.
    #[must_use]
    pub fn is_retryable(&self) -> bool {
        match self {
            Self::ConnectionTimeout { .. } => true,
            Self::ConnectivityCheckFailed(e) => {
                // `object_store` reports a request that got no answer as `Generic`, like an
                // error answer without its own variant, such as `400 Bad Request`, so only
                // the error chain tells them apart.
                std::iter::successors(std::error::Error::source(e), |e| e.source())
                    .any(<dyn std::error::Error>::is::<HttpError>)
            }
            _ => false,
        }
    }
}

impl mosaicod_core::error::PublicError for Error {
    fn error(&self) -> mosaicod_core::Error {
        use mosaicod_core::Error;

        match self {
            Self::MissingCredentials(_) => Error::invalid_configuration(
                "object store credentials".to_owned(),
                self.to_string(),
            ),
            Self::InvalidEndpoint(_) => {
                Error::invalid_configuration("object store endpoint".to_owned(), self.to_string())
            }
            Self::InvalidBucket(_) => {
                Error::invalid_configuration("object store bucket".to_owned(), self.to_string())
            }
            Self::InvalidRegion(_) => {
                Error::invalid_configuration("object store region".to_owned(), self.to_string())
            }
            Self::InvalidAccessKey => {
                Error::invalid_configuration("object store access key".to_owned(), self.to_string())
            }
            Self::InvalidSecretKey => {
                Error::invalid_configuration("object store secret key".to_owned(), self.to_string())
            }
            Self::DirCreationFailed(_, _) => Error::invalid_configuration(
                "object store local directory".to_owned(),
                self.to_string(),
            ),
            Self::ConnectionTimeout {
                timeout,
                last_failure,
            } => Error::invalid_configuration(
                "object store connection".to_owned(),
                format!(
                    "timed out after {timeout:?}{}: check that the endpoint is reachable and, when no access/secret keys are set, that instance credentials (e.g. IMDS) are available.",
                    failure_suffix(last_failure.as_deref())
                ),
            ),
            Self::ConnectivityCheckFailed(err) => {
                Error::invalid_configuration("object store connection".to_owned(), err.to_string())
            }
            _ => Error::internal(Some("store failed".to_owned())),
        }
    }
}

/// Converts a filesystem path to an `object_store` path.
#[inline]
fn to_object_path(path: impl AsRef<std::path::Path>) -> object_store::path::Path {
    object_store::path::Path::from(path.as_ref().to_string_lossy().into_owned())
}

#[inline]
/// Check if a given bucket name is valid: non-empty, only ASCII letters, digits, `.`
/// and `-`, and not `.` or `..`.
fn is_valid_bucket_name(bucket: &str) -> bool {
    !bucket.is_empty()
        && !matches!(bucket, "." | "..")
        && bucket
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-'))
}

#[inline]
/// Check if a given region is valid.
fn is_valid_region(region: &str) -> bool {
    !region.is_empty()
        && !region
            .chars()
            .any(|c| c.is_whitespace() || c.is_control() || c == '/')
}

#[inline]
/// Check if a given access key is valid. Providers pick their own allowed characters
/// (e.g. `MinIO` accepts `/` and `=`), so only what breaks the header itself is rejected.
fn is_valid_access_key(access_key: &str) -> bool {
    !access_key.is_empty()
        && !access_key
            .chars()
            .any(|c| c.is_whitespace() || c.is_control() || c == ',')
}

#[inline]
/// Check if a given secret key is valid. The secret is only used as the HMAC key when
/// signing, so no character can break a request, and inner whitespace is accepted by
/// some providers (e.g. `MinIO`). Surrounding whitespace never works: AWS secrets don't
/// contain whitespace, and `MinIO` trims its own secret.
fn is_valid_secret_key(secret_key: &str) -> bool {
    !secret_key.is_empty() && secret_key.trim() == secret_key
}

/// A configuration builder for initializing a storage backend.
#[derive(Debug, Clone)]
pub struct Builder {
    /// The base URL of the storage service.
    ///
    /// To configure the store to use local filesystem use `file:///`.
    pub endpoint: url::Url,

    /// The name of the specific bucket to access.
    pub bucket: String,

    /// The region where the bucket is located (e.g. `eu-south-1`).
    ///
    /// Region is a general concept shared by many cloud storage services.
    /// For example, an S3 store uses it to sign requests, so on AWS it must
    /// match the region of the bucket. It is ignored for `file://`
    /// endpoints. When `None`, the client default (`us-east-1`) is used.
    pub region: Option<String>,

    /// The access key for the storage bucket.
    ///
    /// If not provided, `object_store` will attempt to resolve credentials
    /// from the EC2 instance role (IAM).
    pub access_key: Option<String>,

    /// The secret key of the storage bucket.
    ///
    /// If not provided, `object_store` will attempt to resolve credentials
    /// from the EC2 instance role (IAM).
    pub secret_key: Option<String>,
}

impl Builder {
    /// Creates a builder for the store at `endpoint`, in the given `bucket`.
    #[must_use]
    pub fn new(endpoint: url::Url, bucket: String) -> Self {
        Self {
            endpoint,
            bucket,
            region: None,
            access_key: None,
            secret_key: None,
        }
    }

    /// Configure credentials to access the object store.
    #[must_use]
    pub fn with_credentials(mut self, key: String, secret: String) -> Self {
        self.access_key = Some(key);
        self.secret_key = Some(secret);
        self
    }

    /// Configure the access key to access the object store.
    #[must_use]
    pub fn with_access_key(mut self, key: String) -> Self {
        self.access_key = Some(key);
        self
    }

    /// Configure the secret key to access the object store.
    #[must_use]
    pub fn with_secret_key(mut self, secret: String) -> Self {
        self.secret_key = Some(secret);
        self
    }

    /// Configure the region of the object store.
    #[must_use]
    pub fn with_region(mut self, region: String) -> Self {
        self.region = Some(region);
        self
    }

    /// Create a new store backend.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - the bucket, the endpoint, the region, the access key or the secret key is not valid;
    /// - only one of the access key and the secret key is set;
    /// - the store cannot be created.
    pub fn build(self) -> Result<Store, Error> {
        if !is_valid_bucket_name(&self.bucket) {
            return Err(Error::InvalidBucket(self.bucket));
        }

        if self.endpoint.scheme() == "file" {
            // If the user provided a `file:///some/local/path` the
            // url will contain a domain == "some"
            if self.endpoint.domain().is_some() {
                return Err(Error::InvalidEndpoint(
                    "relative path are not supported, please provide an absolute path using the `file:///` URI scheme."
                        .to_owned(),
                ));
            }
            // Merge the endpoint path and the bucket in a unique path.
            // For example if the endpoint is `file:///tmp` and the bucket
            // is `mosaico` file will be saved into /tmp/mosaico
            let path = self
                .endpoint
                .to_file_path()
                .map_err(|()| Error::InvalidEndpoint(self.endpoint.to_string()))?;

            let path = path.join(self.bucket);
            return Store::try_from_filesystem(&path);
        }

        let (access_key, secret_key) = match (self.access_key, self.secret_key) {
            (Some(ak), Some(sk)) => {
                if !is_valid_access_key(&ak) {
                    return Err(Error::InvalidAccessKey);
                }
                if !is_valid_secret_key(&sk) {
                    return Err(Error::InvalidSecretKey);
                }
                (Some(ak), Some(sk))
            }
            (None, None) => (None, None),
            (Some(_), None) => {
                return Err(Error::MissingCredentials("secret key".to_owned()));
            }
            (None, Some(_)) => {
                return Err(Error::MissingCredentials("access key".to_owned()));
            }
        };

        if let Some(region) = &self.region
            && !is_valid_region(region)
        {
            return Err(Error::InvalidRegion(region.clone()));
        }

        Store::try_from_s3_store(
            self.endpoint,
            &self.bucket,
            self.region,
            access_key,
            secret_key,
        )
    }
}

pub struct ObjectMeta {
    pub size: u64,
    pub last_modified: jiff::Timestamp,
}

#[derive(Debug, Clone)]
pub enum Target {
    Filesystem(std::path::PathBuf),
    S3Compatible(url::Url),
}

/// Implements the object storage client for the application.
///
/// It provides methods to read, write, list, and delete byte-level data
/// from S3-compatible object storage services or local filesystem.
#[derive(Debug, Clone)]
pub struct Store {
    pub url_schema: Url,

    target: Target,

    driver: Arc<dyn ObjectStore>,
    registry: Arc<dyn ObjectStoreRegistry>,

    /// The client used by [`Store::check_connectivity`]. It retries an error that may go
    /// away, such as `503 Service Unavailable`, until the timeout of the check expires,
    /// while `driver` gives up after a few retries.
    check_driver: Arc<dyn ObjectStore>,

    /// The last failed request of `check_driver`, reported when the check times out.
    check_failure: LastFailure,
}

pub type StoreRef = Arc<Store>;

impl Store {
    /// Create a new store configured to work with the local filesystem.
    ///
    /// # Errors
    ///
    /// Returns an error if the directory at `path` cannot be created or cannot be used as a
    /// store.
    pub fn try_from_filesystem(path: impl AsRef<std::path::Path>) -> Result<Self, Error> {
        // Create the directory structure if not existing
        std::fs::create_dir_all(&path).map_err(|e| {
            Error::DirCreationFailed(path.as_ref().to_string_lossy().to_string(), e)
        })?;

        let storage = Arc::new(TracedStore::new(
            LocalFileSystem::new_with_prefix(path.as_ref())?.with_automatic_cleanup(true),
        ));

        let bucket_url =
            Url::parse("file://").map_err(|_| Error::InvalidEndpoint("file://".to_owned()))?;

        // Create object store registry (for datafusion support)
        let registry = Arc::new(DefaultObjectStoreRegistry::default());
        registry.register_store(&bucket_url, storage.clone());

        Ok(Self {
            url_schema: bucket_url,
            target: Target::Filesystem(path.as_ref().to_owned()),
            driver: storage.clone(),
            registry,
            check_driver: storage,
            check_failure: LastFailure::default(),
        })
    }

    /// Create a new store configured to work with an s3-compatible system.
    ///
    /// # Errors
    ///
    /// Returns an error if `bucket` cannot be used in a URL or if the S3 client cannot be
    /// built.
    pub fn try_from_s3_store(
        endpoint: url::Url,
        bucket: &str,
        region: Option<String>,
        access_key: Option<String>,
        secret_key: Option<String>,
    ) -> Result<Self, Error> {
        trace!(
            "creating object driver for a s3 compatible store, endpoint: {}",
            endpoint
        );

        // We map a url parse error into a bad bucket since `s3://` is a valid url
        // and only problem we can get from this is a bucket name non url safe
        let bucket_url = Url::parse(&format!("s3://{bucket}"))
            .map_err(|_| Error::InvalidBucket("non URL safe string".to_owned()))?;

        // The `object_store` HTTP client is built without a bundled crypto
        // provider, so we install aws-lc-rs, which supports post-quantum key
        // exchange, as the process default. An error only means that a
        // provider is already installed.
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();

        // Setup connection with object storage service
        let mut s3_builder = AmazonS3Builder::new()
            .with_endpoint(endpoint.to_string())
            .with_bucket_name(bucket)
            .with_allow_http(true);

        if let (Some(access_key), Some(secret_key)) = (access_key, secret_key) {
            s3_builder = s3_builder
                .with_access_key_id(access_key)
                .with_secret_access_key(secret_key);
        }

        if let Some(region) = region {
            s3_builder = s3_builder.with_region(region);
        }

        // The timeout of `check_connectivity` bounds the retries, not the retry
        // configuration.
        let check_retry = RetryConfig {
            backoff: BackoffConfig {
                max_backoff: CONNECTIVITY_CHECK_MAX_BACKOFF,
                ..Default::default()
            },
            max_retries: usize::MAX,
            retry_timeout: Duration::MAX,
        };
        let check_failure = LastFailure::default();
        let check_storage = Arc::new(
            s3_builder
                .clone()
                .with_retry(check_retry)
                .with_http_connector(RecordingConnector(check_failure.clone()))
                .build()?,
        );
        let storage = Arc::new(TracedStore::new(s3_builder.build()?));

        // Create object store registry (for datafusion support)
        let registry = Arc::new(DefaultObjectStoreRegistry::default());
        registry.register_store(&bucket_url, storage.clone());

        Ok(Self {
            url_schema: bucket_url,
            target: Target::S3Compatible(endpoint),
            driver: storage.clone(),
            registry: registry.clone(),
            check_driver: check_storage,
            check_failure,
        })
    }

    /// Returns the object store registry to give to a `DataFusion` runtime.
    ///
    /// The registry has one entry, which maps [`Store::url_schema`] (`file://` or
    /// `s3://<bucket>`) to the client of the object store. A `DataFusion` runtime built with
    /// this registry can then read the files saved in the object store through that URL.
    #[must_use]
    pub fn registry(&self) -> Arc<dyn ObjectStoreRegistry> {
        self.registry.clone()
    }

    /// Returns where the data of this store is kept.
    #[must_use]
    pub fn target(&self) -> &Target {
        &self.target
    }

    /// Reads the object at `path`.
    ///
    /// Returns the content of the object.
    ///
    /// # Errors
    ///
    /// Returns an error if the object does not exist or cannot be read.
    pub async fn read_bytes(&self, path: impl AsRef<std::path::Path>) -> Result<Vec<u8>, Error> {
        Ok(self
            .driver
            .get(&to_object_path(&path))
            .await?
            .bytes()
            .await?
            .into())
    }

    /// Writes `bytes` to the object at `path`, replacing it if it exists.
    ///
    /// # Errors
    ///
    /// Returns an error if the object cannot be written.
    pub async fn write_bytes(
        &self,
        path: impl AsRef<std::path::Path>,
        bytes: impl Into<bytes::Bytes>,
    ) -> Result<(), Error> {
        self.driver
            .put(&to_object_path(&path), PutPayload::from_bytes(bytes.into()))
            .await?;

        Ok(())
    }

    /// Returns a list of elements located at the given `path`.
    ///
    /// If an extension is provided, the results will be filtered to include only
    /// the elements whose extension matches exactly.
    ///
    /// # Errors
    ///
    /// Returns an error if the objects cannot be listed.
    pub async fn list(
        &self,
        path: impl AsRef<std::path::Path>,
        extension: Option<&str>,
    ) -> Result<Vec<String>, Error> {
        let mut list_stream = self.driver.list(Some(&to_object_path(&path)));

        let mut locations = Vec::new();
        while let Some(elem) = list_stream.try_next().await? {
            let location = &elem.location;
            // If some extension is provided:
            // - check if current element has an extension, if has no extension
            //   should the excluded
            // - if has an extension but is different from the one provided shoukd
            //   be excluded
            if let Some(ext) = extension {
                if let Some(path_ext) = location.extension() {
                    if path_ext != ext {
                        continue;
                    }
                } else {
                    continue;
                }
            }
            locations.push(location.to_string());
        }

        Ok(locations)
    }

    /// Lists the folders located directly under the given `path`.
    ///
    /// Returns the path of each folder.
    ///
    /// # Errors
    ///
    /// Returns an error if the folders cannot be listed.
    pub async fn list_subfolders(
        &self,
        path: impl AsRef<std::path::Path>,
    ) -> Result<Vec<String>, Error> {
        let subfolders = self
            .driver
            .list_with_delimiter(Some(&to_object_path(&path)))
            .await?
            .common_prefixes
            .into_iter()
            .map(Into::into)
            .collect();

        Ok(subfolders)
    }

    /// Checks whether an object exists at `path`.
    ///
    /// Returns `true` if the object exists, and `false` otherwise.
    ///
    /// # Errors
    ///
    /// Returns an error if the store cannot tell whether the object exists.
    pub async fn exists(&self, path: impl AsRef<std::path::Path>) -> Result<bool, Error> {
        match self.driver.head(&to_object_path(&path)).await {
            Ok(_) => Ok(true),
            Err(object_store::Error::NotFound { .. }) => Ok(false),
            Err(e) => Err(e.into()),
        }
    }

    /// Reads the metadata of the object at `path`.
    ///
    /// Returns the size and the last modification time of the object, or `None` if it does
    /// not exist.
    ///
    /// # Errors
    ///
    /// Returns an error if the store cannot be queried or if the last modification time is
    /// not supported.
    pub async fn meta(
        &self,
        path: impl AsRef<std::path::Path>,
    ) -> Result<Option<ObjectMeta>, Error> {
        let head_res = self.driver.head(&to_object_path(&path)).await;

        match head_res {
            Ok(head) => Ok(Some(ObjectMeta {
                last_modified: jiff::Timestamp::try_from(std::time::SystemTime::from(
                    head.last_modified,
                ))
                .map_err(Error::UnsupportedLastModified)?,
                size: head.size,
            })),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(e)?,
        }
    }

    /// Deletes the object at `path`.
    ///
    /// # Errors
    ///
    /// Returns an error if the object cannot be deleted.
    pub async fn delete(&self, path: impl AsRef<std::path::Path>) -> Result<(), Error> {
        Ok(self.driver.delete(&to_object_path(&path)).await?)
    }

    /// Deletes recursively all objects under a given path.
    ///
    /// # Errors
    ///
    /// Returns an error if the objects cannot be listed or one of them cannot be deleted.
    pub async fn delete_recursive(&self, path: impl AsRef<std::path::Path>) -> Result<(), Error> {
        self.driver
            .list(Some(&to_object_path(&path)))
            .map(|meta| async move { self.driver.delete(&meta?.location).await })
            .buffer_unordered(constants::MAX_BUFFERED_FUTURES)
            .try_collect::<()>()
            .await?;

        Ok(())
    }

    /// Checks store connectivity and authorization by executing a probe listing against the root.
    ///
    /// This validates that credentials (or IAM instance roles) are valid, the bucket exists,
    /// and that the daemon is authorized to access it.
    ///
    /// While the object store is unreachable or answers with an error that may go away, such
    /// as `503 Service Unavailable`, the check keeps trying until `timeout` expires, then
    /// returns [`Error::ConnectionTimeout`] with the reason of the last failed request. Any
    /// other error answer, such as for wrong credentials or a missing bucket, is returned at
    /// once.
    ///
    /// # Errors
    ///
    /// Returns [`Error::ConnectionTimeout`] if the check does not succeed before `timeout`, and
    /// [`Error::ConnectivityCheckFailed`] if the object store answers with any other error.
    pub async fn check_connectivity(&self, timeout: Duration) -> Result<(), Error> {
        self.check_failure.take();
        let mut list_stream = self.check_driver.list(None);
        tokio::time::timeout(timeout, list_stream.next())
            .await
            .map_err(|_| Error::ConnectionTimeout {
                timeout,
                last_failure: self.check_failure.take(),
            })?
            .transpose()
            .map_err(Error::ConnectivityCheckFailed)?;
        Ok(())
    }
}

impl traits::AsyncWriteToPath for Store {
    #[expect(
        clippy::manual_async_fn,
        reason = "trait requires impl Future return type"
    )]
    fn write_to_path(
        &self,
        path: impl AsRef<std::path::Path>,
        buf: impl Into<bytes::Bytes>,
    ) -> impl Future<Output = std::io::Result<()>> {
        async move {
            self.write_bytes(&path, buf).await.map_err(|e| {
                std::io::Error::other(format!(
                    "unable to write data to store on path {}: {}",
                    path.as_ref().display(),
                    e
                ))
            })
        }
    }
}

/// Provides a temporary store wrapper for testing.
///
/// This module contains a [`Store`] struct which wraps a `super::StoreRef` and manages
/// a temporary directory on the filesystem. When the [`Store`] struct is dropped,
/// it automatically deletes the directory it was created with, cleaning up all resources.
/// This is useful for integration tests that need a real store instance.
#[cfg(any(test, feature = "testing"))]
pub mod testing {
    use std::ops::Deref;
    use std::sync::Arc;

    use tracing::error;

    #[derive(Clone)]
    pub struct Store {
        inner: super::StoreRef,
        pub root: std::path::PathBuf,
    }

    impl Store {
        /// Creates a new temporary [`Store`] at the specified root path.
        ///
        /// The path **must not** exist, as it will be created by this function
        /// and recursively deleted when the returned [`Store`] is dropped.
        ///
        /// # Errors
        ///
        /// Returns an error if `path` already exists or if the store cannot be created there.
        pub fn new(path: impl AsRef<std::path::Path>) -> Result<Self, Box<dyn std::error::Error>> {
            if path.as_ref().exists() {
                Err(format!(
                    "directory {} already exist, can't be used as temporary store since at the end will be deleted",
                    path.as_ref().display()
                ))?;
            }

            let store = super::Store::try_from_filesystem(path.as_ref())?;

            Ok(Self {
                root: path.as_ref().to_path_buf(),
                inner: Arc::new(store),
            })
        }

        /// Creates a new temporary [`Store`] in a randomly named directory inside `/tmp`.
        ///
        /// The store's directory will be automatically deleted when the [`Store`] is dropped.
        /// The directory name is based on the current timestamp.
        ///
        /// # Errors
        ///
        /// Returns an error if the store cannot be created.
        pub fn new_random_on_tmp() -> Result<Self, Box<dyn std::error::Error>> {
            let random_location = mosaicod_core::random::alphabetic(10);
            let path: std::path::PathBuf = format!("/tmp/{random_location}").parse()?;
            Self::new(path)
        }
    }

    impl Drop for Store {
        fn drop(&mut self) {
            if let Err(e) = std::fs::remove_dir_all(&self.root) {
                // Don't do anything if somebody else has already deleted the folder.
                if e.kind() != std::io::ErrorKind::NotFound {
                    error!("Error: failed to delete test store directory: {}", e);
                }
            }
        }
    }

    impl Deref for Store {
        type Target = super::StoreRef;

        fn deref(&self) -> &Self::Target {
            &self.inner
        }
    }
}

/// Formats `last_failure` to end the message of [`Error::ConnectionTimeout`].
fn failure_suffix(last_failure: Option<&str>) -> String {
    last_failure.map_or_default(|failure| format!(", last failure: {failure}"))
}

/// The reason of the last failed request sent through a [`RecordingConnector`].
#[derive(Debug, Default, Clone)]
struct LastFailure(Arc<Mutex<Option<String>>>);

impl LastFailure {
    fn set(&self, failure: String) {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = Some(failure);
    }

    fn take(&self) -> Option<String> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner).take()
    }
}

/// HTTP connector that records in a [`LastFailure`] why each failed request failed.
///
/// When the connectivity check times out, the retries of `object_store` have hidden why its
/// requests failed, so the check reports the last failure recorded here.
#[derive(Debug)]
struct RecordingConnector(LastFailure);

impl HttpConnector for RecordingConnector {
    fn connect(&self, options: &ClientOptions) -> object_store::Result<HttpClient> {
        Ok(HttpClient::new(RecordingService {
            client: ReqwestConnector::default().connect(options)?,
            last_failure: self.0.clone(),
        }))
    }
}

#[derive(Debug)]
struct RecordingService {
    client: HttpClient,
    last_failure: LastFailure,
}

#[async_trait]
impl HttpService for RecordingService {
    async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        let result = self.client.execute(request).await;
        match &result {
            Ok(response) if !response.status().is_success() => {
                self.last_failure.set(response.status().to_string());
            }
            Err(e) => self.last_failure.set(with_sources(e)),
            Ok(_) => {}
        }
        result
    }
}

#[cfg(test)]
mod test {
    use mosaicod_core::{traits::AsyncWriteToPath, types};
    use object_store::client::HttpErrorKind;

    use super::*;

    #[test]
    fn only_requests_without_answer_are_retried() {
        let failed_request = object_store::Error::Generic {
            store: "S3",
            source: Box::new(HttpError::new(
                HttpErrorKind::Connect,
                std::io::Error::from(std::io::ErrorKind::ConnectionRefused),
            )),
        };
        let error_answer = object_store::Error::PermissionDenied {
            path: String::new(),
            source: "403 Forbidden".into(),
        };

        assert!(
            Error::ConnectionTimeout {
                timeout: Duration::from_secs(1),
                last_failure: None,
            }
            .is_retryable()
        );
        assert!(Error::ConnectivityCheckFailed(failed_request).is_retryable());
        assert!(!Error::ConnectivityCheckFailed(error_answer).is_retryable());
    }

    /// Checks that filesystem store works, writing and reading data to `/tmp` directory
    ///
    /// To avoid to delete system files the test directories are created in `/tmp` and are not removed automatically.
    #[tokio::test]
    async fn test_filesystem_store() {
        let bucket = types::DateTime::now().fmt_to_ms();
        let endpoint = "file:///tmp".parse().unwrap();

        let store = Builder::new(endpoint, bucket).build().unwrap();

        assert!(
            store
                .check_connectivity(std::time::Duration::from_secs(1))
                .await
                .is_ok()
        );

        let sample = "Some example text";
        let buffer = sample.as_bytes();

        let target = "write_text";
        store.write_to_path(&target, buffer).await.unwrap();
        let read_buffer = store.read_bytes(&target).await.unwrap();
        assert_eq!(buffer, read_buffer);

        let target = "test_dir/write_text";
        store.write_to_path(&target, buffer).await.unwrap();
        let read_buffer = store.read_bytes(&target).await.unwrap();
        assert_eq!(buffer, read_buffer);

        assert_eq!(store.list("", None).await.unwrap().len(), 2);
    }

    #[tokio::test]
    #[cfg_attr(miri, ignore = "Miri cannot execute aws-lc C code")]
    async fn test_store_check_connectivity_timeout() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let endpoint = format!("http://127.0.0.1:{port}").parse().unwrap();

        let store = Builder::new(endpoint, "my-bucket".to_owned())
            .with_credentials("access-key".to_owned(), "secret".to_owned())
            .build()
            .unwrap();

        let res = store
            .check_connectivity(std::time::Duration::from_millis(50))
            .await;
        assert!(matches!(res, Err(Error::ConnectionTimeout { .. })));
    }

    /// Starts an HTTP server that answers the first `failures` requests with `failure`,
    /// then every other one with an empty bucket listing. Returns its endpoint.
    fn serve(failure: &'static str, failures: usize) -> url::Url {
        use std::io::{Read, Write};

        const EMPTY_LISTING: &str = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
            <ListBucketResult><Name>my-bucket</Name><Prefix></Prefix><KeyCount>0</KeyCount>\
            <MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated></ListBucketResult>";

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        std::thread::spawn(move || {
            for (served, stream) in listener.incoming().enumerate() {
                let mut stream = stream.unwrap();
                let _ = stream.read(&mut [0; 4096]);
                let response = if served < failures {
                    format!("HTTP/1.1 {failure}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                } else {
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\n\
                         Content-Length: {}\r\nConnection: close\r\n\r\n{EMPTY_LISTING}",
                        EMPTY_LISTING.len()
                    )
                };
                let _ = stream.write_all(response.as_bytes());
            }
        });
        format!("http://127.0.0.1:{port}").parse().unwrap()
    }

    fn s3_store(endpoint: url::Url) -> Store {
        Builder::new(endpoint, "my-bucket".to_owned())
            .with_credentials("access-key".to_owned(), "secret".to_owned())
            .build()
            .unwrap()
    }

    #[tokio::test]
    #[cfg_attr(miri, ignore = "Miri cannot execute aws-lc C code")]
    async fn check_connectivity_waits_for_a_store_that_is_starting() {
        // More failures than the 10 retries of the default retry configuration.
        let store = s3_store(serve("503 Service Unavailable", 12));

        let res = store.check_connectivity(Duration::from_secs(30)).await;
        assert!(res.is_ok(), "{res:?}");
    }

    #[tokio::test]
    #[cfg_attr(miri, ignore = "Miri cannot execute aws-lc C code")]
    async fn check_connectivity_times_out_on_a_store_that_stays_unavailable() {
        let store = s3_store(serve("503 Service Unavailable", usize::MAX));

        let res = store.check_connectivity(Duration::from_secs(1)).await;
        assert!(
            matches!(
                &res,
                Err(Error::ConnectionTimeout { last_failure: Some(failure), .. })
                    if failure == "503 Service Unavailable"
            ),
            "{res:?}"
        );
    }

    #[tokio::test]
    #[cfg_attr(miri, ignore = "Miri cannot execute aws-lc C code")]
    async fn check_connectivity_times_out_with_the_reason_of_a_refused_connection() {
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let store = s3_store(format!("http://127.0.0.1:{port}").parse().unwrap());

        let res = store.check_connectivity(Duration::from_secs(1)).await;
        assert!(
            matches!(
                &res,
                Err(Error::ConnectionTimeout { last_failure: Some(failure), .. })
                    if failure.to_lowercase().contains("connection refused")
            ),
            "{res:?}"
        );
    }

    #[tokio::test]
    #[cfg_attr(miri, ignore = "Miri cannot execute aws-lc C code")]
    async fn check_connectivity_stops_at_once_on_an_error_answer() {
        let store = s3_store(serve("403 Forbidden", usize::MAX));

        let res = store.check_connectivity(Duration::from_secs(30)).await;
        assert!(
            matches!(&res, Err(e @ Error::ConnectivityCheckFailed(_)) if !e.is_retryable()),
            "{res:?}"
        );
    }

    #[test]
    fn test_filesystem_store_endpoint_fs_relative() {
        let bucket = types::DateTime::now().fmt_to_ms();
        // Now we are testing a file:// non RFC8089 filesystem
        // url that should throw an error
        let endpoint = "file://tmp".parse().unwrap();

        let res = Builder::new(endpoint, bucket).build();

        dbg!(&res);
        assert!(matches!(res, Err(Error::InvalidEndpoint(_))));
    }

    #[test]
    fn test_filesystem_store_endpoint_fs_bad_bucket() {
        // We are testing a bad bucket name contaning additonal slashes
        let bucket = "bad/bucket".to_owned();

        let endpoint = "file://tmp".parse().unwrap();

        let res = Builder::new(endpoint, bucket).build();

        dbg!(&res);
        assert!(matches!(res, Err(Error::InvalidBucket(_))));
    }

    #[test]
    fn test_is_valid_bucket_name() {
        for bucket in ["my-bucket", "my.bucket", "MyBucket", "20261020"] {
            assert!(is_valid_bucket_name(bucket), "{bucket:?} should be valid");
        }

        for bucket in [
            "",
            ".",
            "..",
            "bücket",
            "my_bucket",
            "my bucket",
            "bad/bucket",
        ] {
            assert!(
                !is_valid_bucket_name(bucket),
                "{bucket:?} should be invalid"
            );
        }
    }

    #[test]
    fn test_filesystem_store_remote_partial_credentials() {
        let bucket = "my-bucket".to_owned();
        let endpoint: url::Url = "dummy://fake.url".parse().unwrap();

        // When only access key is set, missing secret key error is returned
        let res = Builder::new(endpoint.clone(), bucket.clone())
            .with_access_key("access-key".to_owned())
            .build();
        assert!(matches!(res, Err(Error::MissingCredentials(ref msg)) if msg == "secret key"));

        // When only secret key is set, missing access key error is returned
        let res = Builder::new(endpoint, bucket)
            .with_secret_key("secret".to_owned())
            .build();
        assert!(matches!(res, Err(Error::MissingCredentials(ref msg)) if msg == "access key"));
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute aws-lc C code")]
    fn test_filesystem_store_remote_without_credentials() {
        let bucket = "my-bucket".to_owned();
        let endpoint: url::Url = "dummy://fake.url".parse().unwrap();

        // When neither key is set, builder succeeds (delegates to IAM instance role)
        let res = Builder::new(endpoint, bucket).build();
        assert!(res.is_ok());
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute aws-lc C code")]
    fn test_filesystem_store_remote() {
        let bucket = "my-bucket".to_owned();

        let endpoint = "dummy://fake.url".parse().unwrap();

        let res = Builder::new(endpoint, bucket)
            .with_credentials("access-key".to_owned(), "secret".to_owned())
            .build();

        dbg!(&res);
        assert!(res.is_ok());
    }

    /// Checks that the region is ignored by the filesystem store.
    #[tokio::test]
    async fn test_filesystem_store_with_region() {
        let bucket = types::DateTime::now().fmt_to_ms();
        let endpoint = "file:///tmp".parse().unwrap();

        let store = Builder::new(endpoint, bucket)
            .with_region("eu-south-1".to_owned())
            .build()
            .unwrap();

        let sample = "Some example text";
        let buffer = sample.as_bytes();

        let target = "write_text";
        store.write_to_path(&target, buffer).await.unwrap();
        let read_buffer = store.read_bytes(&target).await.unwrap();
        assert_eq!(buffer, read_buffer);
    }

    /// Checks that custom region names are accepted, since S3-compatible
    /// services (e.g. `MinIO`, Ceph) allow them.
    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute aws-lc C code")]
    fn test_remote_store_custom_region() {
        let bucket = "my-bucket".to_owned();

        let endpoint = "dummy://fake.url".parse().unwrap();

        let res = Builder::new(endpoint, bucket)
            .with_region("my-custom-region".to_owned())
            .with_credentials("access-key".to_owned(), "secret".to_owned())
            .build();

        dbg!(&res);
        assert!(res.is_ok());
    }

    #[test]
    fn test_is_valid_region() {
        for region in ["eu-south-1", "auto", "My_Region"] {
            assert!(is_valid_region(region), "{region:?} should be valid");
        }

        for region in [
            "",
            " eu-south-1",
            "eu-south-1 ",
            " ",
            "eu\tsouth-1",
            "eu\u{0}south",
            "eu/south-1",
        ] {
            assert!(!is_valid_region(region), "{region:?} should be invalid");
        }
    }

    #[test]
    fn test_is_valid_access_key() {
        for access_key in ["AKIAIOSFODNN7EXAMPLE", "minio/user", "key=value"] {
            assert!(
                is_valid_access_key(access_key),
                "{access_key:?} should be valid"
            );
        }

        for access_key in [
            "",
            " access-key",
            "access-key ",
            " ",
            "access\tkey",
            "access\u{0}key",
            "access,key",
        ] {
            assert!(
                !is_valid_access_key(access_key),
                "{access_key:?} should be invalid"
            );
        }
    }

    #[test]
    fn test_remote_store_invalid_region() {
        let bucket = "my-bucket".to_owned();

        let endpoint = "dummy://fake.url".parse().unwrap();

        let res = Builder::new(endpoint, bucket)
            .with_region(" eu-south-1".to_owned())
            .with_credentials("access-key".to_owned(), "secret".to_owned())
            .build();

        assert!(matches!(res, Err(Error::InvalidRegion(_))));
    }

    #[test]
    fn test_remote_store_invalid_access_key() {
        let bucket = "my-bucket".to_owned();

        let endpoint = "dummy://fake.url".parse().unwrap();

        let res = Builder::new(endpoint, bucket)
            .with_credentials("access key".to_owned(), "secret".to_owned())
            .build();

        assert!(matches!(res, Err(Error::InvalidAccessKey)));
    }

    #[test]
    fn test_is_valid_secret_key() {
        for secret_key in ["wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY", "pass word 123"] {
            assert!(
                is_valid_secret_key(secret_key),
                "{secret_key:?} should be valid"
            );
        }

        for secret_key in ["", " ", " secret", "secret ", "secret\n", "\tsecret"] {
            assert!(
                !is_valid_secret_key(secret_key),
                "{secret_key:?} should be invalid"
            );
        }
    }

    #[test]
    fn test_remote_store_invalid_secret_key() {
        let bucket = "my-bucket".to_owned();

        let endpoint = "dummy://fake.url".parse().unwrap();

        let res = Builder::new(endpoint, bucket)
            .with_credentials("access-key".to_owned(), "secret ".to_owned())
            .build();

        assert!(matches!(res, Err(Error::InvalidSecretKey)));
    }
}
