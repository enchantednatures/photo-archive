//! RAW decoding through the camera's embedded preview.
//!
//! A 50 MP demosaic costs 1.5-3 s of CPU per file. Every consumer RAW format
//! embeds a full- or half-resolution JPEG preview produced by the camera, so
//! decoding that preview costs ~30 ms and is what makes this pipeline viable.
//! Full demosaic is the fallback, not the default.

use std::path::Path;

use image::DynamicImage;
use rawler::decoders::RawDecodeParams;
use rawler::global_loader;
use rawler::rawsource::RawSource;

use super::measure::MeasureError;

/// Extracts the embedded preview, if one exists.
///
/// Returns `Ok(None)` when the format has no preview: callers then fall back to
/// [`decode_full`] rather than failing, because some cameras write RAW with no
/// JPEG preview at all.
pub fn decode_preview(bytes: &[u8], path: &Path) -> Result<Option<DynamicImage>, MeasureError> {
    let source = RawSource::new_from_slice(bytes).with_path(path);
    let loader = global_loader();
    let decoder = loader
        .get_decoder(&source)
        .map_err(|e| MeasureError::Decode(e.to_string()))?;

    match decoder.preview_image(&source, &RawDecodeParams::default()) {
        Ok(Some(preview)) => Ok(Some(preview)),
        Ok(None) => Ok(None),
        // A malformed preview payload is not fatal: the full image may still
        // decode. The caller decides which error to surface.
        Err(_) => Ok(None),
    }
}

/// Full demosaic. Slow; only used when no preview is available.
pub fn decode_full(bytes: &[u8], path: &Path) -> Result<DynamicImage, MeasureError> {
    let source = RawSource::new_from_slice(bytes).with_path(path);
    let loader = global_loader();
    let decoder = loader
        .get_decoder(&source)
        .map_err(|e| MeasureError::Decode(e.to_string()))?;

    decoder
        .full_image(&source, &RawDecodeParams::default())
        .map_err(|e| MeasureError::Decode(e.to_string()))?
        .ok_or_else(|| MeasureError::Decode("RAW has no full image".to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn non_raw_bytes_are_rejected_without_panicking() {
        // rawler must fail cleanly on arbitrary input; a panic here would take
        // down the whole worker on a single corrupt upload.
        let result = decode_preview(b"not a raw file", Path::new("x.arw"));
        assert!(result.is_err() || matches!(result, Ok(None)));
    }
}
