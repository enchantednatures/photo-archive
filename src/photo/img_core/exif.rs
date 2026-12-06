//! EXIF parsing.
//!
//! Only the container header is read; EXIF lives near the start of every
//! supported format, so this never needs the whole 60 MB buffer.

use chrono::{DateTime, NaiveDateTime, TimeZone, Utc};
use exif::{Tag, Value};

use crate::photo::model::ExifMetadata;

/// EXIF timestamps carry no timezone (`DateTimeOriginal` is local wall clock).
/// Values are therefore stored as UTC and compared as UTC. The dedup window is
/// measured in seconds, so a wrong zone still matches within a burst; absolute
/// order — which is what the keeper ranking needs — is unaffected.
const EXIF_DATETIME_FORMAT: &str = "%Y:%m:%d %H:%M:%S";

/// Hemisphere/datum refs. These tags can appear before or after the value tags
/// they qualify, so they are collected in a first pass.
#[derive(Debug, Clone, Copy, Default)]
struct GpsRefs {
    south: bool,
    west: bool,
    below_sea_level: bool,
}

/// Parses EXIF tags from a container header.
///
/// Returns `None` when the file has no EXIF block at all (screenshots,
/// re-exported images, some PNGs). An image without EXIF is still analysable.
pub fn parse_exif(bytes: &[u8]) -> Option<ExifMetadata> {
    let mut cursor = std::io::Cursor::new(bytes);
    let parsed = exif::Reader::new().read_from_container(&mut cursor).ok()?;

    let refs = collect_gps_refs(&parsed);

    let mut meta = ExifMetadata::default();
    for field in parsed.fields() {
        apply_field(&mut meta, field, refs);
    }
    Some(meta)
}

fn collect_gps_refs(parsed: &exif::Exif) -> GpsRefs {
    let mut refs = GpsRefs::default();
    for field in parsed.fields() {
        match field.tag {
            Tag::GPSLatitudeRef => {
                refs.south = ascii(field).is_some_and(|v| v.trim().eq_ignore_ascii_case("S"));
            }
            Tag::GPSLongitudeRef => {
                refs.west = ascii(field).is_some_and(|v| v.trim().eq_ignore_ascii_case("W"));
            }
            Tag::GPSAltitudeRef => {
                refs.below_sea_level = matches!(short_field(field), Some(1));
            }
            _ => {}
        }
    }
    refs
}

/// Applies one tag. Unknown tags are ignored: a RAW file carries hundreds.
fn apply_field(meta: &mut ExifMetadata, field: &exif::Field, refs: GpsRefs) {
    match field.tag {
        Tag::DateTimeOriginal => {
            if meta.exif_capture_date.is_none()
                && let Some(parsed) = ascii(field).and_then(|text| parse_exif_datetime(&text))
            {
                meta.exif_capture_date = Some(parsed);
            }
        }
        Tag::SubSecTimeOriginal => {
            meta.exif_subsec_time = ascii(field).map(|s| s.trim().to_string());
            if let (Some(subsec), Some(base)) =
                (meta.exif_subsec_time.as_deref(), meta.exif_capture_date)
                && let Some(offset) = subsec_offset(subsec)
            {
                meta.exif_capture_date = base.checked_add_signed(offset);
            }
        }
        Tag::Make => {
            if meta.camera_make.is_none() {
                meta.camera_make = ascii(field).map(|s| s.trim().to_string());
            }
        }
        Tag::Model => {
            if meta.camera_model.is_none() {
                meta.camera_model = ascii(field).map(|s| s.trim().to_string());
            }
        }
        Tag::LensModel => meta.lens_model = ascii(field).map(|s| s.trim().to_string()),
        Tag::BodySerialNumber => meta.body_serial = ascii(field).map(|s| s.trim().to_string()),
        Tag::FocalLength => meta.focal_length_mm = rational_field(field).map(|v| v as f32),
        Tag::FocalLengthIn35mmFilm => meta.focal_length_35mm = short_field(field).map(i32::from),
        Tag::FNumber => meta.aperture_f_number = rational_field(field).map(|v| v as f32),
        Tag::ExposureTime => meta.exposure_time_sec = rational_field(field),
        Tag::PhotographicSensitivity => meta.iso = short_field(field).map(i32::from),
        Tag::ExposureBiasValue => meta.exposure_bias_ev = srational_field(field).map(|v| v as f32),
        Tag::Flash => meta.flash_fired = short_field(field).map(|v| v & 0b1 == 1),
        Tag::MeteringMode => meta.metering_mode = short_field(field).map(metering_mode),
        Tag::Orientation => meta.orientation = short_field(field).map(i32::from),
        Tag::Software => meta.software = ascii(field).map(|s| s.trim().to_string()),
        Tag::GPSLatitude => {
            meta.gps_lat = gps_degrees(field).map(|v| if refs.south { -v } else { v });
        }
        Tag::GPSLongitude => {
            meta.gps_lon = gps_degrees(field).map(|v| if refs.west { -v } else { v });
        }
        Tag::GPSAltitude => {
            meta.gps_altitude_m = rational_field(field).map(|v| {
                if refs.below_sea_level {
                    -(v as f32)
                } else {
                    v as f32
                }
            });
        }
        _ => {}
    }
}

fn gps_degrees(field: &exif::Field) -> Option<f64> {
    let Value::Rational(parts) = &field.value else {
        return None;
    };
    if parts.len() < 3 {
        return None;
    }
    let to_f = |r: &exif::Rational| {
        if r.denom == 0 {
            0.0
        } else {
            f64::from(r.num) / f64::from(r.denom)
        }
    };
    Some(to_f(&parts[0]) + to_f(&parts[1]) / 60.0 + to_f(&parts[2]) / 3600.0)
}

fn parse_exif_datetime(text: &str) -> Option<DateTime<Utc>> {
    let trimmed = text.trim().trim_end_matches('\0');
    NaiveDateTime::parse_from_str(trimmed, EXIF_DATETIME_FORMAT)
        .ok()
        .and_then(|naive| Utc.from_local_datetime(&naive).single())
}

/// `SubSecTimeOriginal` is a digit string such as `"123"` meaning 123 ms.
fn subsec_offset(digits: &str) -> Option<chrono::TimeDelta> {
    let digits: String = digits.chars().filter(char::is_ascii_digit).collect();
    if digits.is_empty() {
        return None;
    }
    let nanos: i64 = format!("{digits:0<9}").get(0..9)?.parse().ok()?;
    Some(chrono::TimeDelta::nanoseconds(nanos))
}

fn ascii(field: &exif::Field) -> Option<String> {
    match &field.value {
        Value::Ascii(chunks) => chunks.first().map(|bytes| {
            let end = bytes.iter().position(|b| *b == 0).unwrap_or(bytes.len());
            String::from_utf8_lossy(&bytes[..end]).to_string()
        }),
        _ => None,
    }
}

fn short_field(field: &exif::Field) -> Option<u16> {
    match &field.value {
        Value::Short(values) => values.first().copied(),
        Value::Byte(values) => values.first().map(|v| u16::from(*v)),
        Value::Long(values) => values.first().and_then(|v| u16::try_from(*v).ok()),
        _ => None,
    }
}

fn ratio(num: u32, denom: u32) -> f64 {
    if denom == 0 {
        0.0
    } else {
        f64::from(num) / f64::from(denom)
    }
}

fn rational_field(field: &exif::Field) -> Option<f64> {
    match &field.value {
        Value::Rational(values) => values.first().map(|r| ratio(r.num, r.denom)),
        _ => None,
    }
}

fn srational_field(field: &exif::Field) -> Option<f64> {
    match &field.value {
        Value::SRational(values) => values.first().map(|r| {
            if r.denom == 0 {
                0.0
            } else {
                r.num as f64 / r.denom as f64
            }
        }),
        _ => None,
    }
}

/// EXIF metering mode codes (EXIF 2.3, tag 0x9207).
fn metering_mode(code: u16) -> String {
    match code {
        0 => "unknown",
        1 => "average",
        2 => "center_weighted_average",
        3 => "spot",
        4 => "multi_spot",
        5 => "pattern",
        6 => "partial",
        255 => "other",
        _ => "reserved",
    }
    .to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use exif::In;

    fn field(tag: Tag, value: Value) -> exif::Field {
        exif::Field {
            tag,
            ifd_num: In::PRIMARY,
            value,
        }
    }

    fn rational(num: u32, denom: u32) -> exif::Rational {
        exif::Rational { num, denom }
    }

    fn apply(meta: &mut ExifMetadata, tag: Tag, value: Value) {
        apply_field(meta, &field(tag, value), GpsRefs::default());
    }

    #[test]
    fn parses_capture_datetime() {
        let mut meta = ExifMetadata::default();
        apply(
            &mut meta,
            Tag::DateTimeOriginal,
            Value::Ascii(vec![b"2024:08:16 12:34:56".to_vec()]),
        );
        assert_eq!(
            meta.exif_capture_date,
            Some(Utc.with_ymd_and_hms(2024, 8, 16, 12, 34, 56).unwrap())
        );
    }

    #[test]
    fn ignores_malformed_datetime() {
        let mut meta = ExifMetadata::default();
        apply(
            &mut meta,
            Tag::DateTimeOriginal,
            Value::Ascii(vec![b"0000:00:00 00:00:00".to_vec()]),
        );
        assert_eq!(meta.exif_capture_date, None);
    }

    #[test]
    fn applies_subsec_offset() {
        let mut meta = ExifMetadata::default();
        apply(
            &mut meta,
            Tag::DateTimeOriginal,
            Value::Ascii(vec![b"2024:08:16 12:34:56".to_vec()]),
        );
        apply(
            &mut meta,
            Tag::SubSecTimeOriginal,
            Value::Ascii(vec![b"123".to_vec()]),
        );

        assert_eq!(meta.exif_subsec_time.as_deref(), Some("123"));
        assert_eq!(
            meta.exif_capture_date.unwrap().timestamp_subsec_millis(),
            123
        );
    }

    #[test]
    fn parses_camera_and_optics() {
        let mut meta = ExifMetadata::default();
        apply(&mut meta, Tag::Make, Value::Ascii(vec![b"SONY\0".to_vec()]));
        apply(
            &mut meta,
            Tag::Model,
            Value::Ascii(vec![b"ILCE-7RM5\0".to_vec()]),
        );
        apply(
            &mut meta,
            Tag::LensModel,
            Value::Ascii(vec![b"FE 35mm F1.4 GM".to_vec()]),
        );
        apply(
            &mut meta,
            Tag::FocalLength,
            Value::Rational(vec![rational(350, 10)]),
        );
        apply(
            &mut meta,
            Tag::FNumber,
            Value::Rational(vec![rational(14, 10)]),
        );
        apply(
            &mut meta,
            Tag::ExposureTime,
            Value::Rational(vec![rational(1, 250)]),
        );
        apply(
            &mut meta,
            Tag::PhotographicSensitivity,
            Value::Short(vec![400]),
        );

        assert_eq!(meta.camera_make.as_deref(), Some("SONY"));
        assert_eq!(meta.camera_model.as_deref(), Some("ILCE-7RM5"));
        assert_eq!(meta.lens_model.as_deref(), Some("FE 35mm F1.4 GM"));
        assert_eq!(meta.focal_length_mm, Some(35.0));
        assert_eq!(meta.aperture_f_number, Some(1.4));
        assert_eq!(meta.exposure_time_sec, Some(0.004));
        assert_eq!(meta.iso, Some(400));
    }

    #[test]
    fn flash_uses_the_low_bit() {
        let mut meta = ExifMetadata::default();
        apply(&mut meta, Tag::Flash, Value::Short(vec![0x19]));
        assert_eq!(meta.flash_fired, Some(true));

        let mut meta = ExifMetadata::default();
        apply(&mut meta, Tag::Flash, Value::Short(vec![0x10]));
        assert_eq!(meta.flash_fired, Some(false));
    }

    #[test]
    fn gps_south_is_negative() {
        let refs = GpsRefs {
            south: true,
            west: true,
            ..Default::default()
        };
        let mut meta = ExifMetadata::default();
        apply_field(
            &mut meta,
            &field(
                Tag::GPSLatitude,
                Value::Rational(vec![rational(33, 1), rational(51, 1), rational(54, 1)]),
            ),
            refs,
        );

        let lat = meta.gps_lat.expect("latitude");
        assert!((lat + 33.865).abs() < 0.001, "got {lat}");
    }

    #[test]
    fn gps_zero_denominator_does_not_panic() {
        let mut meta = ExifMetadata::default();
        apply_field(
            &mut meta,
            &field(
                Tag::GPSLongitude,
                Value::Rational(vec![rational(1, 0), rational(0, 0), rational(0, 0)]),
            ),
            GpsRefs::default(),
        );
        assert_eq!(meta.gps_lon, Some(0.0));
    }

    #[test]
    fn gps_altitude_below_sea_level_is_negative() {
        let refs = GpsRefs {
            below_sea_level: true,
            ..Default::default()
        };
        let mut meta = ExifMetadata::default();
        apply_field(
            &mut meta,
            &field(Tag::GPSAltitude, Value::Rational(vec![rational(120, 1)])),
            refs,
        );
        assert_eq!(meta.gps_altitude_m, Some(-120.0));
    }

    #[test]
    fn metering_mode_names() {
        assert_eq!(metering_mode(5), "pattern");
        assert_eq!(metering_mode(3), "spot");
        assert_eq!(metering_mode(999), "reserved");
    }
}
