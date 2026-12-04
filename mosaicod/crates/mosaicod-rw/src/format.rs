//!
//! Format properties definitions
//!
//! This module implements the Strategy pattern to encapsulate format-specific
//! configurations. Each format variant has its own strategy that defines compression settings,
//! file extensions, and reading options.

use std::sync::Arc;

use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::ListingOptions;
use datafusion::prelude::*;
use mosaicod_config::default;
use mosaicod_core::{constants, traits::AsExtension, types};
use parquet::{
    basic::{Compression, ZstdLevel},
    file::properties::{EnabledStatistics, WriterProperties, WriterVersion},
    schema::types::ColumnPath,
};

/// ZSTD compression level of the ragged and image formats, a good balance between
/// compression ratio and speed.
const ZSTD_COMPRESSION_LEVEL: i32 = 5;

// ////////////////////////////////////////////////////////////////////////////
// Format Properties Traits
// ////////////////////////////////////////////////////////////////////////////

/// Base strategy trait for all storage formats.
///
/// This trait defines the minimal interface that all formats must satisfy.
///
/// The set of formats is closed and every format is Parquet-based: a new format
/// implements this trait and [`ParquetFormatProperties`], and is added as a variant
/// of [`AnyFormatProperties`].
pub trait FormatProperties: AsExtension + Send + Sync {
    /// Returns a human-readable name for this format strategy.
    fn name(&self) -> &'static str;
}

/// Strategy trait for Parquet-based storage formats.
///
/// Extends `FormatStrategy` with Parquet-specific configuration for compression,
/// statistics, and DataFusion integration. Formats that store data as Parquet
/// files should implement this trait.
pub trait ParquetFormatProperties: FormatProperties {
    /// Returns the Parquet writer properties configured for this format.
    fn writer_properties(&self) -> WriterProperties;

    /// Returns DataFusion ListingOptions configured for reading files in this format.
    fn listing_options(&self) -> ListingOptions {
        // Keep schema/field-level metadata (e.g. client-supplied metadata written at
        // `do_put` time) instead of having DataFusion strip it during schema inference.
        let parquet_format = ParquetFormat::default().with_skip_metadata(false);

        ListingOptions::new(Arc::new(parquet_format))
            .with_file_extension(format!(".{}", self.as_extension()))
            .with_file_sort_order(vec![vec![
                // null_first set to FALSE to match datafusion ASC ordering while retrieving data.
                col(constants::ARROW_SCHEMA_COLUMN_NAME_INDEX_TIMESTAMP).sort(true, false),
            ]])
    }

    /// Preallocates memory for the internal writer buffer to avoid dynamic resizing.
    ///
    /// Set this close to your target chunk size, accounting for potential
    /// serialization overshoot. Different compression formats and schemas
    /// will affect the final peak memory footprint.
    fn buffer_capacity(&self) -> usize {
        // (cabba) NOTE: not tuned yet :)
        ((default::params()
            .parquet_in_memory_encoding_buffer_size
            .value as f64)
            * 1.1) as usize
    }
}

// ////////////////////////////////////////////////////////////////////////////
// Formats Implementation
// ////////////////////////////////////////////////////////////////////////////

/// Writer properties of the ZSTD-compressed formats.
///
/// Uses ZSTD compression at [`ZSTD_COMPRESSION_LEVEL`] with optimized timestamp column handling:
/// - Timestamp column is uncompressed for fast range queries
/// - Bloom filters enabled on timestamp for efficient filtering
/// - Page-level statistics on timestamp for predicate pushdown.
fn zstd_writer_properties() -> WriterProperties {
    let ts_path = ColumnPath::from(constants::ARROW_SCHEMA_COLUMN_NAME_INDEX_TIMESTAMP);

    WriterProperties::builder()
        .set_writer_version(WriterVersion::PARQUET_2_0)
        .set_compression(Compression::ZSTD(
            ZstdLevel::try_new(ZSTD_COMPRESSION_LEVEL).expect("valid ZSTD compression level"),
        ))
        .set_dictionary_enabled(false)
        .set_statistics_enabled(EnabledStatistics::None)
        // Timestamp column: uncompressed for fast seeking
        .set_column_compression(ts_path.clone(), Compression::UNCOMPRESSED)
        .set_column_statistics_enabled(ts_path.clone(), EnabledStatistics::Page)
        .set_column_bloom_filter_enabled(ts_path, true)
        .build()
}

/// Strategy for standard columnar data with fixed-width columns.
/// Uses Parquet 2.0 with default compression settings.
#[derive(Debug)]
pub struct DefaultFormatProperties;

impl AsExtension for DefaultFormatProperties {
    fn as_extension(&self) -> String {
        constants::ext::PARQUET.to_owned()
    }
}

impl FormatProperties for DefaultFormatProperties {
    fn name(&self) -> &'static str {
        "default"
    }
}

impl ParquetFormatProperties for DefaultFormatProperties {
    fn writer_properties(&self) -> WriterProperties {
        WriterProperties::builder()
            .set_writer_version(WriterVersion::PARQUET_2_0)
            .build()
    }
}

/// Properties for ragged/variable-length data (nested or list-like structures).
///
/// Uses the same ZSTD-compressed writer properties as [`ImageFormatProperties`],
/// with an uncompressed and indexed timestamp column.
#[derive(Debug)]
pub struct RaggedFormatProperties;

impl AsExtension for RaggedFormatProperties {
    fn as_extension(&self) -> String {
        constants::ext::PARQUET.to_owned()
    }
}

impl FormatProperties for RaggedFormatProperties {
    fn name(&self) -> &'static str {
        "ragged"
    }
}

impl ParquetFormatProperties for RaggedFormatProperties {
    fn writer_properties(&self) -> WriterProperties {
        zstd_writer_properties()
    }
}

/// Format properties for images and dense multi-dimensional arrays.
///
/// Uses the same ZSTD-compressed writer properties as [`RaggedFormatProperties`],
/// with an uncompressed and indexed timestamp column.
#[derive(Debug)]
pub struct ImageFormatProperties;

impl AsExtension for ImageFormatProperties {
    fn as_extension(&self) -> String {
        constants::ext::PARQUET.to_owned()
    }
}

impl FormatProperties for ImageFormatProperties {
    fn name(&self) -> &'static str {
        "image"
    }
}

impl ParquetFormatProperties for ImageFormatProperties {
    fn writer_properties(&self) -> WriterProperties {
        zstd_writer_properties()
    }

    fn buffer_capacity(&self) -> usize {
        // (cabba) NOTE: not tuned yet :)
        ((default::params()
            .parquet_in_memory_encoding_buffer_size
            .value as f64)
            * 1.3) as usize
    }
}

/// The properties of a format chosen at runtime from a [`types::Format`].
///
/// Dispatches each call to the properties of the selected format.
#[derive(Debug)]
pub enum AnyFormatProperties {
    /// Properties of [`types::Format::Default`].
    Default(DefaultFormatProperties),
    /// Properties of [`types::Format::Ragged`].
    Ragged(RaggedFormatProperties),
    /// Properties of [`types::Format::Image`].
    Image(ImageFormatProperties),
}

impl AsExtension for AnyFormatProperties {
    fn as_extension(&self) -> String {
        match self {
            Self::Default(p) => p.as_extension(),
            Self::Ragged(p) => p.as_extension(),
            Self::Image(p) => p.as_extension(),
        }
    }
}

impl FormatProperties for AnyFormatProperties {
    fn name(&self) -> &'static str {
        match self {
            Self::Default(p) => p.name(),
            Self::Ragged(p) => p.name(),
            Self::Image(p) => p.name(),
        }
    }
}

impl ParquetFormatProperties for AnyFormatProperties {
    fn writer_properties(&self) -> WriterProperties {
        match self {
            Self::Default(p) => p.writer_properties(),
            Self::Ragged(p) => p.writer_properties(),
            Self::Image(p) => p.writer_properties(),
        }
    }

    fn listing_options(&self) -> ListingOptions {
        match self {
            Self::Default(p) => p.listing_options(),
            Self::Ragged(p) => p.listing_options(),
            Self::Image(p) => p.listing_options(),
        }
    }

    fn buffer_capacity(&self) -> usize {
        match self {
            Self::Default(p) => p.buffer_capacity(),
            Self::Ragged(p) => p.buffer_capacity(),
            Self::Image(p) => p.buffer_capacity(),
        }
    }
}

/// Returns the base properties for this format variant.
///
/// Use this method when you only need format-agnostic behavior like
/// file extension or format name.
///
/// # Example
///
/// ```
/// use mosaicod_core::{traits::AsExtension, types::Format};
/// use mosaicod_rw::{FormatProperties, ToProperties};
///
/// let props = Format::Default.to_properties();
/// let file_ext = props.as_extension();
/// let name = props.name();
/// ```
pub trait ToProperties {
    fn to_properties(&self) -> AnyFormatProperties;
}

fn as_format_property(format: &types::Format) -> AnyFormatProperties {
    match format {
        types::Format::Default => AnyFormatProperties::Default(DefaultFormatProperties),
        types::Format::Ragged => AnyFormatProperties::Ragged(RaggedFormatProperties),
        types::Format::Image => AnyFormatProperties::Image(ImageFormatProperties),
    }
}

impl ToProperties for types::Format {
    fn to_properties(&self) -> AnyFormatProperties {
        as_format_property(self)
    }
}

/// Returns the Parquet-specific properties of this format.
///
/// Use this method when you need Parquet-specific configuration like
/// writer properties or DataFusion listing options. Every format is
/// Parquet-based.
///
/// # Example
///
/// ```
/// use mosaicod_core::types::Format;
/// use mosaicod_rw::{ParquetFormatProperties, ToParquetProperties};
///
/// let props = Format::Default.to_parquet_properties();
/// let wprops = props.writer_properties();
/// let loptions = props.listing_options();
/// ```
pub trait ToParquetProperties {
    fn to_parquet_properties(&self) -> AnyFormatProperties;
}

impl ToParquetProperties for types::Format {
    fn to_parquet_properties(&self) -> AnyFormatProperties {
        as_format_property(self)
    }
}

// ////////////////////////////////////////////////////////////////////////////
// TEST
// ////////////////////////////////////////////////////////////////////////////

#[cfg(test)]
mod tests {
    use mosaicod_core::types::Format;

    use super::*;

    const DATA_COLUMN: &str = "data";

    #[test]
    fn strategy_names() {
        assert_eq!(Format::Default.to_properties().name(), "default");
        assert_eq!(Format::Ragged.to_properties().name(), "ragged");
        assert_eq!(Format::Image.to_properties().name(), "image");
    }

    #[test]
    fn strategy_extensions() {
        assert_eq!(Format::Default.to_properties().as_extension(), "parquet");
        assert_eq!(Format::Ragged.to_properties().as_extension(), "parquet");
        assert_eq!(Format::Image.to_properties().as_extension(), "parquet");
    }

    fn checked_columns() -> [ColumnPath; 2] {
        [
            ColumnPath::from(DATA_COLUMN),
            ColumnPath::from(constants::ARROW_SCHEMA_COLUMN_NAME_INDEX_TIMESTAMP),
        ]
    }

    /// Compares the compression, dictionary and statistics settings of `column`.
    fn assert_same_column_settings(
        actual: &WriterProperties,
        expected: &WriterProperties,
        column: &ColumnPath,
    ) {
        assert_eq!(actual.compression(column), expected.compression(column));
        assert_eq!(
            actual.dictionary_enabled(column),
            expected.dictionary_enabled(column)
        );
        assert_eq!(
            actual.statistics_enabled(column),
            expected.statistics_enabled(column)
        );
    }

    fn skip_metadata(options: &ListingOptions) -> bool {
        options
            .format
            .downcast_ref::<ParquetFormat>()
            .expect("listing options read Parquet files")
            .options()
            .global
            .skip_metadata
    }

    #[test]
    fn default_format_uses_parquet_2_with_default_settings() {
        let properties = Format::Default.to_parquet_properties().writer_properties();
        let parquet_defaults = WriterProperties::builder().build();

        assert_eq!(properties.writer_version(), WriterVersion::PARQUET_2_0);
        for column in checked_columns() {
            assert_same_column_settings(&properties, &parquet_defaults, &column);
            assert!(properties.bloom_filter_properties(&column).is_none());
        }
    }

    #[test]
    fn zstd_formats_compress_data_and_index_the_timestamp_column() {
        let zstd = Compression::ZSTD(ZstdLevel::try_new(5).expect("valid ZSTD compression level"));
        let data = ColumnPath::from(DATA_COLUMN);
        let timestamp = ColumnPath::from(constants::ARROW_SCHEMA_COLUMN_NAME_INDEX_TIMESTAMP);

        for format in [Format::Ragged, Format::Image] {
            let properties = format.to_parquet_properties().writer_properties();

            assert_eq!(properties.writer_version(), WriterVersion::PARQUET_2_0);

            assert_eq!(properties.compression(&data), zstd);
            assert!(!properties.dictionary_enabled(&data));
            assert_eq!(
                properties.statistics_enabled(&data),
                EnabledStatistics::None
            );
            assert!(properties.bloom_filter_properties(&data).is_none());

            assert_eq!(
                properties.compression(&timestamp),
                Compression::UNCOMPRESSED
            );
            assert!(!properties.dictionary_enabled(&timestamp));
            assert_eq!(
                properties.statistics_enabled(&timestamp),
                EnabledStatistics::Page
            );
            assert!(properties.bloom_filter_properties(&timestamp).is_some());
        }
    }

    #[test]
    fn listing_options_read_sorted_parquet_files_with_metadata() {
        let sort_order = vec![vec![
            col(constants::ARROW_SCHEMA_COLUMN_NAME_INDEX_TIMESTAMP).sort(true, false),
        ]];

        for format in [Format::Default, Format::Ragged, Format::Image] {
            let options = format.to_parquet_properties().listing_options();

            assert_eq!(options.file_extension, ".parquet");
            assert_eq!(options.file_sort_order, sort_order);
            assert!(!skip_metadata(&options));
        }
    }

    #[test]
    fn image_format_has_a_larger_buffer_capacity() {
        mosaicod_config::testing::load();

        assert!(
            Format::Image.to_parquet_properties().buffer_capacity()
                > Format::Default.to_parquet_properties().buffer_capacity()
        );
        assert_eq!(
            Format::Ragged.to_parquet_properties().buffer_capacity(),
            Format::Default.to_parquet_properties().buffer_capacity()
        );
    }
}
