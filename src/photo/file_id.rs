//! Deterministic identity for archived photos.
//!
//! Kafka delivery is at-least-once, and the same object is observed twice when
//! a bucket notification and a backfill listing both see it. Minting a random
//! UUID per delivery would split one photo into several `file_id`s and corrupt
//! the dedup clustering, so the id is a pure function of the object identity.

use uuid::Uuid;

/// Namespace for photo file ids. Changing this value re-keys every existing
/// row, so treat it as a schema version rather than a constant to tidy up.
pub const PHOTO_FILE_NAMESPACE: Uuid = Uuid::from_u128(0x6f1c_7a52_9b3e_4c1d_8e2a_7d5b_4c3a_2f10);

/// Namespace for photo object ids (the archive path, independent of version).
pub const PHOTO_OBJECT_NAMESPACE: Uuid = Uuid::from_u128(0x2b8e_4d61_5c7a_4f93_a1d0_3e6b_9c48_75f2);

/// Separator that cannot appear in an S3 key, so `(bucket, key, etag)` triples
/// cannot collide by concatenation.
const SEPARATOR: char = '\u{1f}';

/// Returns the stable `file_id` for an object version.
///
/// # Arguments
///
/// * `bucket` - Bucket name
/// * `key` - Object key
/// * `etag` - Object ETag, already normalised (quotes stripped)
///
/// # Example
///
/// ```ignore
/// let id = file_id("photo-archive-app-data", "2024/08/DSC04921.ARW", "8f9d2a1b");
/// assert_eq!(id, file_id("photo-archive-app-data", "2024/08/DSC04921.ARW", "8f9d2a1b"));
/// ```
pub fn file_id(bucket: &str, key: &str, etag: &str) -> Uuid {
    let identity = format!("{bucket}{SEPARATOR}{key}{SEPARATOR}{etag}");
    Uuid::new_v5(&PHOTO_FILE_NAMESPACE, identity.as_bytes())
}

/// Returns the object id for a bucket/key pair, ignoring the version.
///
/// This is the only identity an `ObjectRemoved` notification can supply (it
/// carries no ETag), so deletion markers are addressed by `object_id` and cover
/// every version of that key.
pub fn object_id(bucket: &str, key: &str) -> Uuid {
    let identity = format!("{bucket}{SEPARATOR}{key}");
    Uuid::new_v5(&PHOTO_OBJECT_NAMESPACE, identity.as_bytes())
}

/// Normalises an S3 ETag.
///
/// Rook/Ceph RGW returns the ETag quoted in listings and unquoted in
/// notifications. Hashing the raw value would give the same object two ids.
pub fn normalize_etag(etag: &str) -> &str {
    etag.trim().trim_matches('"')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn is_stable_across_calls() {
        let first = file_id("b", "k", "e");
        let second = file_id("b", "k", "e");
        assert_eq!(first, second);
        assert_eq!(first.get_version_num(), 5);
    }

    #[test]
    fn distinguishes_each_component() {
        let base = file_id("b", "k", "e");
        assert_ne!(base, file_id("b2", "k", "e"));
        assert_ne!(base, file_id("b", "k2", "e"));
        assert_ne!(base, file_id("b", "k", "e2"));
    }

    #[test]
    fn separator_prevents_concatenation_collisions() {
        // ("ab", "c") and ("a", "bc") must not produce the same id.
        assert_ne!(file_id("x", "ab", "c"), file_id("x", "a", "bc"));
    }

    #[test]
    fn object_id_ignores_version() {
        let bucket = "photo-archive-app-data";
        let key = "2024/08/DSC04921.ARW";
        // A re-upload changes file_id but must keep the same object identity.
        assert_eq!(object_id(bucket, key), object_id(bucket, key));
        assert_ne!(file_id(bucket, key, "a"), file_id(bucket, key, "b"));
        assert_ne!(object_id(bucket, key), object_id(bucket, "other"));
        assert_ne!(object_id(bucket, key), file_id(bucket, key, ""));
    }

    #[test]
    fn normalize_etag_strips_quotes_and_space() {
        assert_eq!(normalize_etag("\"8f9d\""), "8f9d");
        assert_eq!(normalize_etag(" 8f9d "), "8f9d");
        assert_eq!(normalize_etag("8f9d"), "8f9d");
    }
}
