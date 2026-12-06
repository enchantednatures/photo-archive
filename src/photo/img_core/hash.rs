//! Perceptual and content hashing.

use image::DynamicImage;
use image_hasher::{HashAlg, HasherConfig, ImageHash};

use crate::photo::model::{ImageHashes, phash_bands};

/// 8x8 = 64-bit hash.
const HASH_SIDE: u32 = 8;

/// BLAKE3 of the object bytes, hex encoded.
///
/// Hashed from the streamed buffer, never from decoded pixels: the same file
/// re-encoded produces different pixels but the same bytes, and byte identity
/// is what Tier 1 dedup matches on.
pub fn blake3_hex(bytes: &[u8]) -> String {
    blake3::hash(bytes).to_hex().to_string()
}

/// Computes the 64-bit perceptual hashes.
///
/// * `phash` — DCT + median (`HashAlg::Median` with `preproc_dct`). Resilient to
///   JPEG compression, colour grading and RAW-to-JPEG conversion.
/// * `dhash` — gradient hash. Cheap secondary filter that rejects most
///   false-positive pHash matches.
///
/// Both are converted to `i64` and split into bands; see [`ImageHashes`].
pub fn compute_hashes(image: &DynamicImage, blake3_hex: String) -> ImageHashes {
    let phash = hash_with(image, HashAlg::Median, true);
    let dhash = hash_with(image, HashAlg::Gradient, false);
    let [b0, b1, b2, b3] = phash_bands(phash);

    ImageHashes {
        blake3_hex,
        phash,
        dhash,
        phash_b0: b0,
        phash_b1: b1,
        phash_b2: b2,
        phash_b3: b3,
    }
}

fn hash_with(image: &DynamicImage, algorithm: HashAlg, dct: bool) -> i64 {
    let mut config = HasherConfig::new()
        .hash_size(HASH_SIDE, HASH_SIDE)
        .hash_alg(algorithm);
    if dct {
        config = config.preproc_dct();
    }
    let hasher = config.to_hasher();
    hash_to_i64(&hasher.hash_image(image))
}

/// Big-endian conversion of the hash bytes.
///
/// 8x8 hashes are exactly 8 bytes. Shorter output (a future hash size change)
/// is right-aligned so the low bits stay the fine-grained gradient bits.
fn hash_to_i64(hash: &ImageHash<Box<[u8]>>) -> i64 {
    let bytes = hash.as_bytes();
    let mut buf = [0u8; 8];
    let take = bytes.len().min(8);
    buf[8 - take..].copy_from_slice(&bytes[bytes.len() - take..]);
    i64::from_be_bytes(buf)
}

#[cfg(test)]
mod tests {
    use super::*;
    use image::{GrayImage, Luma};

    fn gradient_image() -> DynamicImage {
        // Horizontal ramp: stable across decoders, non-degenerate.
        let gray = GrayImage::from_fn(32, 32, |x, _| Luma([(x * 8) as u8]));
        DynamicImage::ImageLuma8(gray)
    }

    fn noise_image(seed: u8) -> DynamicImage {
        let gray = GrayImage::from_fn(32, 32, |x, y| {
            Luma([(x as u8).wrapping_mul(31) ^ (y as u8).wrapping_mul(seed)])
        });
        DynamicImage::ImageLuma8(gray)
    }

    #[test]
    fn blake3_is_stable_and_hex() {
        let a = blake3_hex(b"hello");
        assert_eq!(a, blake3_hex(b"hello"));
        assert_ne!(a, blake3_hex(b"hello "));
        assert_eq!(a.len(), 64);
        assert!(a.chars().all(|c| c.is_ascii_hexdigit()));
    }

    #[test]
    fn identical_images_hash_identically() {
        let image = gradient_image();
        let a = compute_hashes(&image, "x".into());
        let b = compute_hashes(&image, "x".into());
        assert_eq!(a.phash, b.phash);
        assert_eq!(a.dhash, b.dhash);
    }

    #[test]
    fn different_images_differ() {
        let a = compute_hashes(&gradient_image(), "x".into());
        let b = compute_hashes(&noise_image(7), "x".into());
        assert_ne!(a.phash, b.phash);
    }

    #[test]
    fn bands_are_derived_from_phash() {
        let hashes = compute_hashes(&gradient_image(), "x".into());
        let [b0, b1, b2, b3] = phash_bands(hashes.phash);
        assert_eq!(
            (
                hashes.phash_b0,
                hashes.phash_b1,
                hashes.phash_b2,
                hashes.phash_b3
            ),
            (b0, b1, b2, b3)
        );
    }

    #[test]
    fn hash_is_64_bits() {
        let hashes = compute_hashes(&gradient_image(), "x".into());
        // A 64-bit hash is only meaningful if it actually uses the high bits.
        assert_ne!(hashes.phash, 0);
    }
}
