//! Photo archive domain.
//!
//! * [`model`] — nested domain types (strong invariants, no `Option` pollution).
//! * [`wire`] — the flat Kafka/Iceberg record built from them.
//! * [`img_core`] — pure, synchronous image analysis.
//! * [`repository`] — the PostgreSQL state machine.
//! * [`queue`] — publish and dead-letter side effects.
//! * [`file_id`] — deterministic object and version identity.

pub mod file_id;
pub mod img_core;
pub mod model;
pub mod queue;
pub mod repository;
pub mod wire;

pub use file_id::{file_id, normalize_etag, object_id};
pub use model::{
    ExifMetadata, ImageAnalysis, ImageHashes, ImageProperties, IngestTask, phash_bands,
};
pub use queue::{Failure, publish_analysis, publish_dead_letter};
pub use repository::{DiscoveredFile, Discovery, FileStatus};
pub use wire::{ImageAnalysisRecord, ObjectFacts, RecordKind};
