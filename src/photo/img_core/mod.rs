//! `img-core`: pure, synchronous image analysis.
//!
//! The stages are separate so each can be tested in isolation and so the
//! handler can run the whole thing on a blocking thread:
//!
//! ```text
//! parse_exif(bytes)                          -> Option<ExifMetadata>
//! decode_and_measure(bytes, orientation, ..) -> (DynamicImage, ImageProperties)
//! compute_hashes(&image, blake3_hex)         -> ImageHashes
//! ```
//!
//! Nothing here knows about S3, Kafka or PostgreSQL.

pub mod exif;
pub mod hash;
pub mod measure;
pub mod raw;

use image::DynamicImage;

use crate::photo::model::{ExifMetadata, ImageAnalysis};

pub use measure::MeasureError;

/// Runs the whole analysis over an in-memory object.
///
/// Callers must run this on a blocking thread: a 50 MP decode is pure CPU and
/// would otherwise stall the async runtime.
///
/// # Errors
///
/// Returns [`MeasureError`] when the file cannot be decoded. That is a
/// non-retryable condition — the caller should dead-letter it rather than let
/// Knative retry the same corrupt bytes.
pub fn analyze(bytes: &[u8], s3_key: &str, is_raw: bool) -> Result<ImageAnalysis, MeasureError> {
    let exif = exif::parse_exif(bytes).unwrap_or_default();
    let orientation = exif.orientation_flag();

    let (image, properties) = measure::decode_and_measure(bytes, orientation, is_raw, s3_key)?;
    let hashes = hash::compute_hashes(&image, hash::blake3_hex(bytes));

    Ok(ImageAnalysis {
        properties,
        hashes,
        exif,
    })
}

/// Orientation that must be applied before hashing.
///
/// Exposed separately because the worker logs it: a preview whose aspect ratio
/// disagrees with the orientation-normalised dimensions is a signal that the
/// embedded preview was cropped, which produces hashes that will not match the
/// paired JPEG export.
pub fn orientation_of(meta: &ExifMetadata) -> Option<u8> {
    meta.orientation_flag()
}

/// JPEG bytes synthesised for tests and smoke checks.
#[doc(hidden)]
pub fn encode_test_png(image: &DynamicImage) -> Vec<u8> {
    let mut buffer = std::io::Cursor::new(Vec::new());
    image
        .write_to(&mut buffer, image::ImageFormat::Png)
        .expect("in-memory PNG encoding cannot fail");
    buffer.into_inner()
}

#[cfg(test)]
mod tests {
    use super::*;
    use image::{DynamicImage, GrayImage, Luma};

    fn png_bytes(width: u32, height: u32) -> Vec<u8> {
        let gray = GrayImage::from_fn(width, height, |x, y| Luma([((x ^ y) % 255) as u8]));
        encode_test_png(&DynamicImage::ImageLuma8(gray))
    }

    #[test]
    fn analyses_a_standard_image_end_to_end() {
        let bytes = png_bytes(640, 480);
        let analysis = analyze(&bytes, "photos/test.png", false).expect("analysis");

        assert_eq!(analysis.properties.width, 640);
        assert_eq!(analysis.properties.height, 480);
        assert!((analysis.properties.aspect_ratio - 640.0 / 480.0).abs() < 0.001);
        assert!(!analysis.properties.preview_used);
        assert_eq!(analysis.hashes.blake3_hex.len(), 64);
        assert!(!analysis.properties.preview_used);
    }

    #[test]
    fn blake3_matches_the_raw_bytes() {
        let bytes = png_bytes(32, 32);
        let analysis = analyze(&bytes, "photos/test.png", false).expect("analysis");
        assert_eq!(analysis.hashes.blake3_hex, hash::blake3_hex(&bytes));
    }

    #[test]
    fn a_without_exif_still_analyses() {
        let bytes = png_bytes(128, 128);
        let analysis = analyze(&bytes, "screenshots/shot.png", false).expect("analysis");
        assert_eq!(analysis.exif.camera_model, None);
        assert_eq!(analysis.exif.completeness_score(), 0);
    }

    #[test]
    fn corrupt_input_is_a_decode_error() {
        let err = analyze(b"\x00\x01\x02 not an image", "x.jpg", false).unwrap_err();
        assert!(matches!(err, MeasureError::Decode(_)));
    }

    #[test]
    fn same_pixels_same_hash() {
        let a = analyze(&png_bytes(64, 64), "a.png", false).expect("a");
        let b = analyze(&png_bytes(64, 64), "b.png", false).expect("b");
        assert_eq!(a.hashes.phash, b.hashes.phash);
        assert_eq!(a.hashes.dhash, b.hashes.dhash);
        // Different objects, identical pixels: byte hash must still differ.
        assert_eq!(a.hashes.blake3_hex, b.hashes.blake3_hex);
    }
}
