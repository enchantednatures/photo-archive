//! Domain types for the photo pipeline.
//!
//! **Nested here, flat on the wire.** These structs carry strong invariants:
//! an `ImageAnalysis` cannot exist without dimensions or hashes, so the optional
//! fields are confined to EXIF (genuinely absent on screenshots and exports).
//! [`crate::photo::wire::ImageAnalysisRecord`] flattens them at the
//! Kafka/Iceberg boundary, where nested `STRUCT` columns would fight z-order and
//! predicate pushdown.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;
use uuid::Uuid;

/// Work item published by the ingest API and by the S3 notification
/// normaliser.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct IngestTask {
    /// Version identity: `UUIDv5(bucket, key, etag)`.
    pub file_id: Uuid,
    /// Object identity: `UUIDv5(bucket, key)`. Stable across re-uploads, which
    /// is what an `ObjectRemoved` notification can address.
    pub object_id: Uuid,
    pub s3_bucket: String,
    pub s3_key: String,
    /// Quotes stripped.
    pub etag: String,
    pub size_bytes: i64,
    pub s3_last_modified: Option<DateTime<Utc>>,
    pub discovered_at: DateTime<Utc>,
}

/// A fully analysed image. Every non-EXIF field is required.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ImageAnalysis {
    pub properties: ImageProperties,
    pub hashes: ImageHashes,
    /// Flattened into the wire record; individual tags stay optional.
    #[serde(flatten)]
    pub exif: ExifMetadata,
}

impl ImageAnalysis {
    /// Capture date, falling back to the caller-supplied default.
    pub fn capture_date(&self, fallback: DateTime<Utc>) -> DateTime<Utc> {
        self.exif.exif_capture_date.unwrap_or(fallback)
    }
}

/// Dimensions and quality signals measured on the decoded pixels.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ImageProperties {
    pub width: i32,
    pub height: i32,
    pub aspect_ratio: f32,
    /// Variance of the 3x3 Laplacian response on a 512px grayscale copy.
    /// Higher is sharper.
    pub sharpness_score: f32,
    pub luminance_mean: f32,
    pub luminance_stddev: f32,
    /// True when the pixels came from an embedded RAW preview rather than a
    /// full demosaic.
    pub preview_used: bool,
}

/// Content and perceptual hashes.
///
/// ## Iceberg compatibility
///
/// `phash` / `dhash` are `i64`, not `u64`: Parquet readers disagree about
/// unsigned 64-bit columns. XOR and `count_ones()` behave identically.
///
/// `phash_b0..b3` are the four 16-bit bands. With a Hamming threshold of 3 the
/// pigeonhole principle guarantees at least one band matches, which turns the
/// near-duplicate join into four equality joins. Always derive them with
/// [`phash_bands`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ImageHashes {
    pub blake3_hex: String,
    pub phash: i64,
    pub dhash: i64,
    pub phash_b0: i32,
    pub phash_b1: i32,
    pub phash_b2: i32,
    pub phash_b3: i32,
}

/// Flattened EXIF tags. Every field is optional by nature.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ExifMetadata {
    pub exif_capture_date: Option<DateTime<Utc>>,
    pub exif_subsec_time: Option<String>,
    pub camera_make: Option<String>,
    pub camera_model: Option<String>,
    pub lens_model: Option<String>,
    pub body_serial: Option<String>,
    pub focal_length_mm: Option<f32>,
    pub focal_length_35mm: Option<i32>,
    pub aperture_f_number: Option<f32>,
    pub exposure_time_sec: Option<f64>,
    pub iso: Option<i32>,
    pub exposure_bias_ev: Option<f32>,
    pub flash_fired: Option<bool>,
    pub metering_mode: Option<String>,
    pub orientation: Option<i32>,
    pub software: Option<String>,
    pub gps_lat: Option<f64>,
    pub gps_lon: Option<f64>,
    pub gps_altitude_m: Option<f32>,
}

impl ExifMetadata {
    /// Count of the tags the keeper ranking treats as "metadata present".
    ///
    /// Mirrors the Spark-side expression so a keeper chosen in SQL and a keeper
    /// chosen by the Rust fallback agree.
    pub fn completeness_score(&self) -> u8 {
        [
            self.exif_capture_date.is_some(),
            self.camera_model.is_some(),
            self.lens_model.is_some(),
            self.iso.is_some(),
            self.gps_lat.is_some(),
        ]
        .iter()
        .filter(|present| **present)
        .count() as u8
    }

    /// EXIF orientation flag, if it is in the documented 1-8 range.
    pub fn orientation_flag(&self) -> Option<u8> {
        self.orientation
            .and_then(|o| u8::try_from(o).ok())
            .filter(|o| (1..=8).contains(o))
    }
}

/// Splits a 64-bit perceptual hash into the four 16-bit bands used by the
/// Iceberg view's multi-index hash join.
pub fn phash_bands(phash: i64) -> [i32; 4] {
    let bits = phash as u64;
    [
        ((bits >> 48) & 0xFFFF) as i32,
        ((bits >> 32) & 0xFFFF) as i32,
        ((bits >> 16) & 0xFFFF) as i32,
        (bits & 0xFFFF) as i32,
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bands_round_trip() {
        let value: u64 = 0xFEDC_BA98_7654_3210;
        assert_eq!(phash_bands(value as i64), [0xFEDC, 0xBA98, 0x7654, 0x3210]);
    }

    #[test]
    fn three_bit_difference_shares_at_least_one_band() {
        let base: u64 = 0;
        for shift in [0u32, 17, 33, 49] {
            let mutated = base ^ (1 << shift) ^ (1 << 16) ^ (1 << 32);
            let changed = phash_bands(base as i64)
                .iter()
                .zip(phash_bands(mutated as i64).iter())
                .filter(|(a, b)| a != b)
                .count();
            assert!(changed <= 3, "3-bit flip changed {changed} bands");
        }
    }

    #[test]
    fn completeness_counts_only_present_tags() {
        let meta = ExifMetadata::default();
        assert_eq!(meta.completeness_score(), 0);

        let meta = ExifMetadata {
            camera_model: Some("X-T5".into()),
            iso: Some(200),
            ..Default::default()
        };
        assert_eq!(meta.completeness_score(), 2);
    }

    #[test]
    fn orientation_flag_rejects_out_of_range() {
        let mut meta = ExifMetadata::default();
        assert_eq!(meta.orientation_flag(), None);
        meta.orientation = Some(6);
        assert_eq!(meta.orientation_flag(), Some(6));
        meta.orientation = Some(9);
        assert_eq!(meta.orientation_flag(), None);
    }
}
