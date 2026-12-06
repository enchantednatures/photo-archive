//! The Kafka / Iceberg record: **flat** on the wire.
//!
//! Parquet shreds nested structs into leaf columns anyway, so nesting buys no
//! storage. It does cost: Spark's `zorder()` struggles with struct paths,
//! `iceberg-rust` + DataFusion pushdown pulls the whole parent struct, and
//! Connect schema evolution is far more reliable for top-level columns.
//!
//! The nested types live in [`super::model`] and are flattened here with
//! `#[serde(flatten)]`, which `serde_json` supports natively. If the sink is
//! later switched to Avro, replace these three flattens with an explicit
//! conversion function: serde's `flatten` buffers fields into an untyped map,
//! which breaks `apache-avro` logical-type resolution.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::model::{ExifMetadata, ImageAnalysis, ImageHashes, ImageProperties};

/// Discriminates analysis rows from deletion markers.
///
/// On the append-only stream a tombstone is a new row, not an update; the view
/// that reads the table resolves "latest row per object" by `analyzed_at`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum RecordKind {
    Analyzed,
    Tombstone,
}

/// Object facts that are known without decoding anything.
#[derive(Debug, Clone)]
pub struct ObjectFacts<'a> {
    pub file_id: Uuid,
    pub object_id: Uuid,
    pub s3_bucket: &'a str,
    pub s3_key: &'a str,
    pub etag: &'a str,
    pub size_bytes: i64,
    pub s3_last_modified: Option<DateTime<Utc>>,
}

impl ObjectFacts<'_> {
    /// Final path component.
    pub fn file_name(&self) -> String {
        self.s3_key
            .rsplit('/')
            .next()
            .unwrap_or(self.s3_key)
            .to_string()
    }

    /// Lowercase extension without the dot.
    pub fn extension(&self) -> String {
        self.file_name()
            .rsplit_once('.')
            .map(|(_, ext)| ext.to_ascii_lowercase())
            .unwrap_or_default()
    }

    /// Camera RAW formats are stored as `BIGINT`-sorted tiers in the keeper
    /// ranking, so this flag decides which file survives a cluster.
    pub fn is_raw(&self) -> bool {
        matches!(
            self.extension().as_str(),
            "arw"
                | "nef"
                | "nrw"
                | "cr2"
                | "cr3"
                | "dng"
                | "raf"
                | "orf"
                | "rw2"
                | "pef"
                | "srw"
                | "x3f"
        )
    }

    /// Best-effort MIME type. RAW formats get `image/x-<vendor>-<fmt>` rather
    /// than a generic `application/octet-stream`, because downstream tools
    /// branch on it.
    pub fn mime_type(&self) -> String {
        match self.extension().as_str() {
            "jpg" | "jpeg" => "image/jpeg".to_string(),
            "png" => "image/png".to_string(),
            "tif" | "tiff" => "image/tiff".to_string(),
            "webp" => "image/webp".to_string(),
            "heic" => "image/heic".to_string(),
            "arw" => "image/x-sony-arw".to_string(),
            "nef" | "nrw" => "image/x-nikon-nef".to_string(),
            "cr2" | "cr3" => "image/x-canon-cr2".to_string(),
            "dng" => "image/x-adobe-dng".to_string(),
            "raf" => "image/x-fuji-raf".to_string(),
            "orf" => "image/x-olympus-orf".to_string(),
            "rw2" => "image/x-panasonic-rw2".to_string(),
            "pef" => "image/x-pentax-pef".to_string(),
            "srw" => "image/x-samsung-srw".to_string(),
            "x3f" => "image/x-sigma-x3f".to_string(),
            "" => "application/octet-stream".to_string(),
            other => format!("application/x-{other}"),
        }
    }
}

/// The row written to `media.image_metadata`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ImageAnalysisRecord {
    pub file_id: Uuid,
    pub object_id: Uuid,
    pub record_kind: RecordKind,
    pub s3_bucket: String,
    pub s3_key: String,
    pub etag: String,
    pub file_name: String,
    pub extension: String,
    pub mime_type: String,
    pub size_bytes: i64,
    pub is_raw: bool,
    pub s3_last_modified: Option<DateTime<Utc>>,
    pub analyzed_at: DateTime<Utc>,
    /// Never null: it backs the Iceberg `years()` partition.
    pub effective_capture_date: DateTime<Utc>,

    // Flattened onto the top-level JSON object when Some; omitted (NULL in
    // Iceberg) on a tombstone.
    #[serde(flatten)]
    pub properties: Option<ImageProperties>,
    #[serde(flatten)]
    pub hashes: Option<ImageHashes>,
    #[serde(flatten)]
    pub exif: Option<ExifMetadata>,
}

impl ImageAnalysisRecord {
    /// Builds an analysis row.
    #[allow(clippy::too_many_arguments)]
    pub fn analyzed(
        facts: &ObjectFacts<'_>,
        analysis: ImageAnalysis,
        analyzed_at: DateTime<Utc>,
    ) -> Self {
        let effective_capture_date = analysis.capture_date(
            facts
                .s3_last_modified
                .unwrap_or(analyzed_at)
                .max(DateTime::<Utc>::MIN_UTC),
        );

        Self {
            file_id: facts.file_id,
            object_id: facts.object_id,
            record_kind: RecordKind::Analyzed,
            s3_bucket: facts.s3_bucket.to_string(),
            s3_key: facts.s3_key.to_string(),
            etag: facts.etag.to_string(),
            file_name: facts.file_name(),
            extension: facts.extension(),
            mime_type: facts.mime_type(),
            size_bytes: facts.size_bytes,
            is_raw: facts.is_raw(),
            s3_last_modified: facts.s3_last_modified,
            analyzed_at,
            effective_capture_date,
            properties: Some(analysis.properties),
            hashes: Some(analysis.hashes),
            exif: Some(analysis.exif),
        }
    }

    /// Builds a deletion marker. No analysis columns: the object is already
    /// gone, so there is nothing left to measure.
    pub fn tombstone(facts: &ObjectFacts<'_>, deleted_at: DateTime<Utc>) -> Self {
        Self {
            file_id: facts.file_id,
            object_id: facts.object_id,
            record_kind: RecordKind::Tombstone,
            s3_bucket: facts.s3_bucket.to_string(),
            s3_key: facts.s3_key.to_string(),
            etag: facts.etag.to_string(),
            file_name: facts.file_name(),
            extension: facts.extension(),
            mime_type: facts.mime_type(),
            size_bytes: facts.size_bytes,
            is_raw: facts.is_raw(),
            s3_last_modified: facts.s3_last_modified,
            analyzed_at: deleted_at,
            effective_capture_date: facts.s3_last_modified.unwrap_or(deleted_at),
            properties: None,
            hashes: None,
            exif: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::photo::model::phash_bands;

    fn facts() -> ObjectFacts<'static> {
        ObjectFacts {
            file_id: Uuid::from_u128(1),
            object_id: Uuid::from_u128(2),
            s3_bucket: "photo-archive-app-data",
            s3_key: "2024/08/DSC04921.ARW",
            etag: "8f9d2a1b",
            size_bytes: 48_234_912,
            s3_last_modified: None,
        }
    }

    fn analysis(capture: Option<DateTime<Utc>>) -> ImageAnalysis {
        let phash = 0x0123_4567_89AB_CDEFi64;
        let [b0, b1, b2, b3] = phash_bands(phash);
        ImageAnalysis {
            properties: ImageProperties {
                width: 9504,
                height: 6336,
                aspect_ratio: 1.5,
                sharpness_score: 1234.5,
                luminance_mean: 110.0,
                luminance_stddev: 42.0,
                preview_used: true,
            },
            hashes: ImageHashes {
                blake3_hex: "abc".into(),
                phash,
                dhash: 7,
                phash_b0: b0,
                phash_b1: b1,
                phash_b2: b2,
                phash_b3: b3,
            },
            exif: ExifMetadata {
                camera_model: Some("ILCE-7RM5".into()),
                exif_capture_date: capture,
                ..Default::default()
            },
        }
    }

    #[test]
    fn analyzed_record_is_flat() {
        let json = serde_json::to_value(ImageAnalysisRecord::analyzed(
            &facts(),
            analysis(None),
            Utc::now(),
        ))
        .expect("serialises");

        // Top-level leaf columns, not nested objects.
        assert_eq!(json["width"], 9504);
        assert_eq!(json["phash"], 0x0123_4567_89AB_CDEFi64);
        assert_eq!(json["phash_b0"], 0x0123);
        assert_eq!(json["camera_model"], "ILCE-7RM5");
        assert_eq!(json["record_kind"], "ANALYZED");
        assert!(json.get("properties").is_none(), "properties must flatten");
        assert!(json.get("hashes").is_none(), "hashes must flatten");
        assert!(json.get("exif").is_none(), "exif must flatten");
    }

    #[test]
    fn tombstone_is_flat_and_carries_no_analysis_columns() {
        let json = serde_json::to_value(ImageAnalysisRecord::tombstone(&facts(), Utc::now()))
            .expect("serialises");

        assert_eq!(json["record_kind"], "TOMBSTONE");
        assert_eq!(json["object_id"], Uuid::from_u128(2).to_string());
        for absent in ["width", "height", "phash", "blake3_hex", "camera_model"] {
            assert!(
                json.get(absent).is_none(),
                "tombstone must not emit {absent}"
            );
        }
    }

    #[test]
    fn capture_date_falls_back_to_last_modified_then_analysis_time() {
        let analyzed_at = Utc::now();
        let record = ImageAnalysisRecord::analyzed(&facts(), analysis(None), analyzed_at);
        assert_eq!(record.effective_capture_date, analyzed_at);

        let mut with_modified = facts();
        with_modified.s3_last_modified = Some(analyzed_at - chrono::Duration::days(30));
        let record = ImageAnalysisRecord::analyzed(&with_modified, analysis(None), analyzed_at);
        assert_eq!(
            record.effective_capture_date,
            analyzed_at - chrono::Duration::days(30)
        );
    }

    #[test]
    fn exif_capture_date_wins_over_fallbacks() {
        let captured = Utc::now() - chrono::Duration::days(400);
        let record = ImageAnalysisRecord::analyzed(&facts(), analysis(Some(captured)), Utc::now());
        assert_eq!(record.effective_capture_date, captured);
    }

    #[test]
    fn object_facts_derive_storage_metadata() {
        let facts = facts();
        assert_eq!(facts.file_name(), "DSC04921.ARW");
        assert_eq!(facts.extension(), "arw");
        assert!(facts.is_raw());
        assert_eq!(facts.mime_type(), "image/x-sony-arw");
    }

    #[test]
    fn jpeg_is_not_raw() {
        let mut facts = facts();
        facts.s3_key = "exports/DSC04921.JPG";
        assert_eq!(facts.extension(), "jpg");
        assert!(!facts.is_raw());
        assert_eq!(facts.mime_type(), "image/jpeg");
    }
}
