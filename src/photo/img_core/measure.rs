//! Decoding and pixel measurement.
//!
//! The RAW path uses `rawler`'s embedded preview instead of a full demosaic:
//! a 50 MP demosaic costs 1.5-3 s of CPU, while decoding the camera's own
//! preview JPEG costs ~30 ms. Full demosaic is used only when no usable preview
//! exists.

use std::path::Path;

use image::metadata::Orientation;
use image::{DynamicImage, GenericImageView, RgbImage};

use crate::photo::model::ImageProperties;

/// Longest edge of the working copy used for luminance, sharpness and hashing.
pub const WORK_SIZE: u32 = 512;

/// Why a file could not be measured.
#[derive(Debug, Clone)]
pub enum MeasureError {
    /// Bytes are not a decodable image (truncated, corrupt, unsupported).
    Decode(String),
    /// Technically decodable but carries no usable pixels.
    Degenerate(String),
}

impl std::fmt::Display for MeasureError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Decode(msg) => write!(f, "decode failed: {msg}"),
            Self::Degenerate(msg) => write!(f, "degenerate image: {msg}"),
        }
    }
}

impl std::error::Error for MeasureError {}

/// Decodes an image and measures its quality signals.
///
/// The orientation is applied **before** measuring: two copies of the same
/// photo that differ only by an EXIF rotation flag and baked-in pixels must
/// produce the same perceptual hash.
pub fn decode_and_measure(
    bytes: &[u8],
    orientation: Option<u8>,
    is_raw: bool,
    s3_key: &str,
) -> Result<(DynamicImage, ImageProperties), MeasureError> {
    let (mut image, preview_used) = if is_raw {
        match super::raw::decode_preview(bytes, Path::new(s3_key))? {
            Some(preview) => (preview, true),
            None => (super::raw::decode_full(bytes, Path::new(s3_key))?, false),
        }
    } else {
        (decode_memory(bytes)?, false)
    };

    if let Some(flag) = orientation
        && let Some(orientation) = Orientation::from_exif(flag)
    {
        image.apply_orientation(orientation);
    }

    let (width, height) = image.dimensions();
    if width == 0 || height == 0 {
        return Err(MeasureError::Degenerate("zero dimensions".to_string()));
    }

    let gray = grayscale_work_copy(&image);
    let (luminance_mean, luminance_stddev) = luminance_stats(&gray);

    Ok((
        image,
        ImageProperties {
            width: i32::try_from(width).unwrap_or(i32::MAX),
            height: i32::try_from(height).unwrap_or(i32::MAX),
            aspect_ratio: width as f32 / height as f32,
            sharpness_score: laplacian_variance(&gray),
            luminance_mean,
            luminance_stddev,
            preview_used,
        },
    ))
}

fn decode_memory(bytes: &[u8]) -> Result<DynamicImage, MeasureError> {
    image::load_from_memory(bytes).map_err(|e| MeasureError::Decode(e.to_string()))
}

/// Downscales once to a bounded grayscale copy, shrinking never upscaling.
pub fn grayscale_work_copy(image: &DynamicImage) -> image::GrayImage {
    let (width, height) = image.dimensions();
    let gray = image.to_luma8();

    let scale = (WORK_SIZE as f32 / width.max(height) as f32).min(1.0);
    let target_w = ((width as f32 * scale).round() as u32).max(1);
    let target_h = ((height as f32 * scale).round() as u32).max(1);

    if target_w == width && target_h == height {
        return gray;
    }
    image::imageops::resize(
        &gray,
        target_w,
        target_h,
        image::imageops::FilterType::Lanczos3,
    )
}

/// Mean and standard deviation of the 0-255 luma values.
///
/// `stddev` is the degeneracy guard: a pitch-black frame (lens cap on) has a
/// near-zero standard deviation and its perceptual hash is meaningless, so the
/// dedup pass skips it rather than clustering every black frame together.
pub fn luminance_stats(gray: &image::GrayImage) -> (f32, f32) {
    let total = gray.width() as f64 * gray.height() as f64;
    if total == 0.0 {
        return (0.0, 0.0);
    }
    let sum: f64 = gray.pixels().map(|p| f64::from(p.0[0])).sum();
    let mean = sum / total;
    let variance = gray
        .pixels()
        .map(|p| {
            let delta = f64::from(p.0[0]) - mean;
            delta * delta
        })
        .sum::<f64>()
        / total;
    (mean as f32, variance.sqrt() as f32)
}

/// Variance of the 3x3 Laplacian response.
///
/// Higher means sharper. Used to pick the keepable frame when timestamps and
/// resolutions tie, so a soft duplicate loses to a crisp one.
pub fn laplacian_variance(gray: &image::GrayImage) -> f32 {
    let (width, height) = gray.dimensions();
    if width < 3 || height < 3 {
        return 0.0;
    }

    let mut responses = Vec::with_capacity(((width - 2) * (height - 2)) as usize);
    for y in 1..height - 1 {
        for x in 1..width - 1 {
            let center = f32::from(gray.get_pixel(x, y).0[0]);
            let up = f32::from(gray.get_pixel(x, y - 1).0[0]);
            let down = f32::from(gray.get_pixel(x, y + 1).0[0]);
            let left = f32::from(gray.get_pixel(x - 1, y).0[0]);
            let right = f32::from(gray.get_pixel(x + 1, y).0[0]);
            responses.push(up + down + left + right - 4.0 * center);
        }
    }

    if responses.is_empty() {
        return 0.0;
    }
    let count = responses.len() as f32;
    let mean = responses.iter().sum::<f32>() / count;
    responses
        .iter()
        .map(|r| (r - mean) * (r - mean))
        .sum::<f32>()
        / count
}

/// Convenience for tests and for callers that need an RGB buffer.
pub fn to_rgb(image: &DynamicImage) -> RgbImage {
    image.to_rgb8()
}

#[cfg(test)]
mod tests {
    use super::*;
    use image::{GrayImage, Luma};

    fn flat_gray(value: u8) -> GrayImage {
        GrayImage::from_pixel(64, 64, Luma([value]))
    }

    fn checkerboard() -> GrayImage {
        GrayImage::from_fn(64, 64, |x, y| {
            if (x / 4 + y / 4) % 2 == 0 {
                Luma([0])
            } else {
                Luma([255])
            }
        })
    }

    #[test]
    fn flat_image_has_zero_sharpness_and_stddev() {
        let gray = flat_gray(128);
        let (mean, stddev) = luminance_stats(&gray);
        assert!((mean - 128.0).abs() < 0.01);
        assert!(stddev < 0.01);
        assert!(laplacian_variance(&gray) < 0.01);
    }

    #[test]
    fn black_frame_is_detectably_degenerate() {
        let (mean, stddev) = luminance_stats(&flat_gray(0));
        assert_eq!(mean, 0.0);
        // Below the 2.0 threshold the dedup pass uses to skip black frames.
        assert!(stddev < 2.0);
    }

    #[test]
    fn checkerboard_is_sharper_than_a_flat_image() {
        let flat = laplacian_variance(&flat_gray(128));
        let edges = laplacian_variance(&checkerboard());
        assert!(edges > flat, "edges {edges} should exceed {flat}");
    }

    #[test]
    fn luminance_stddev_matches_a_known_distribution() {
        // Half 0, half 255 -> mean 127.5, population stddev 127.5.
        let gray = GrayImage::from_fn(64, 64, |x, _| if x < 32 { Luma([0]) } else { Luma([255]) });
        let (mean, stddev) = luminance_stats(&gray);
        assert!((mean - 127.5).abs() < 0.01);
        assert!((stddev - 127.5).abs() < 0.01);
    }

    #[test]
    fn work_copy_is_bounded_and_keeps_aspect() {
        let image = DynamicImage::ImageLuma8(GrayImage::from_pixel(2048, 1024, Luma([7])));
        let gray = grayscale_work_copy(&image);
        assert_eq!(gray.dimensions(), (512, 256));
    }

    #[test]
    fn small_images_are_not_upscaled() {
        let image = DynamicImage::ImageLuma8(flat_gray(9));
        let gray = grayscale_work_copy(&image);
        assert_eq!(gray.dimensions(), (64, 64));
    }

    #[test]
    fn corrupt_bytes_are_a_decode_error() {
        let err = decode_and_measure(b"not an image", None, false, "x.jpg").unwrap_err();
        assert!(matches!(err, MeasureError::Decode(_)));
    }
}
