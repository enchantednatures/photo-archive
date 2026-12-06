# Photo Analysis & Deduplication Pipeline

This service is the control plane for a photo archive: it discovers object
versions in Rook-Ceph, queues them for analysis, tracks their state in
PostgreSQL, and owns the (human-approved) cleanup lifecycle.

The analytical store is Apache Iceberg, populated by an Iceberg Kafka Connect
sink from the `image-analyzed` topic. That is deliberately **not** this
service's job: writing Parquet per request would produce millions of tiny files
and fight the catalog for commits.

## Topology

```
Rook-Ceph RGW ──(bucket notification)──▶ photo-archive-app-data-put
                                              │
POST /api/v1/ingest ──(OpenDAL list)──────────┤
                                              ▼
                                     Knative KafkaSource (32 consumers)
                                              ▼
                                    Broker (32 partitions) → Trigger
                                              ▼
                                     photo-archive (Knative Service)
                                       │            │
                       image-analyzed  │            │  image-ingest-dlq
                                       ▼            ▼
                              Iceberg Connect   (replay / ops)
                                       ▼
                                  Iceberg tables
```

Bucket notifications are configured by the `ksvc` chart (`notifications.put`)
on the `<project>-app-data` bucket. The notification is bound to **that** bucket
only, which is why the archive lives in the app-data claim rather than a
separately provisioned bucket.

## Topics

| Topic | Direction | Partitions | Contract |
|---|---|---|---|
| `image-ingest` | consume | 32 | `IngestTask` — `file_id`, bucket, key, etag, size |
| `image-analyzed` | publish | 32 | `ImageAnalysis` (see `src/photo/model.rs`) |
| `image-ingest-dlq` | publish | 32 | `file_id`, key, reason, `failed_at` |

Three invariants are enforced in code and covered by unit tests:

1. **`publish_topic` must differ from `topic`.** `KafkaConfig::validate` rejects
   a configuration where they are equal; otherwise the worker re-consumes its
   own output.
2. **`dlq_topic` must differ from both.** A poison file must never be replayed
   as work.
3. **Topic names contain no dots.** The chart derives Kubernetes object names
   from the topic (`<project>-<topic>-dlq`), and Service names are RFC 1035
   labels.

`KafkaConfig::effective_dlq_topic` defaults to `<topic>-dlq` when unset.

## Deterministic identity

`file_id = UUIDv5(namespace, "bucket\u{1f}key\u{1f}etag")`.

Kafka delivery is at-least-once and the same object is observed twice when a
notification and a backfill listing overlap. Random ids would split one photo
into several rows and silently corrupt the clustering. A changed ETag is a
**new** row by design: it is a different object version, and the previous version
stays addressable for dedup.

ETags are normalised (quotes stripped) before hashing, because RGW quotes them
in listings and not always in notifications.

## PostgreSQL state machine

`discovered_files` moves `QUEUED → ANALYZED | FAILED`, and
`→ RECOMMENDED_DELETE → DELETED`. Discovery uses
`ON CONFLICT (s3_bucket, s3_key, etag) DO NOTHING ... RETURNING`, so only
genuinely new object versions are published; re-listing a prefix is idempotent.

Status transitions are written as literal SQL rather than bound parameters:
sqlx sends `TEXT`, and Postgres will not implicitly cast a text parameter to the
`file_status` enum.

`cleanup_recommendations` keeps the approval lifecycle (`PENDING_APPROVAL`,
`APPROVED`, `EXECUTED`, `REJECTED`) and is scoped to a `dedup_runs` snapshot.
`cleanup_whitelist` holds human overrides.

## Why recommendations are not an Iceberg view

The candidate *computation* runs in Spark over Iceberg. The recommendation
*records* stay in Postgres, because:

- An Iceberg view is recomputed per query, so an approved row would change
  identity between approvals.
- A whitelist in Postgres cannot be joined from an Iceberg view without a
  federated catalog.
- The lifecycle is transactional and belongs next to the data it protects.

The nightly Spark job materialises `media.dedup_candidates`; `POST
/api/v1/dedup/run` (not yet implemented) pages that table, filters the
whitelist, and inserts `cleanup_recommendations` under a new `dedup_run_id`.

## Nested in Rust, flat on the wire

`photo::model` carries strong invariants: `ImageAnalysis` cannot exist without
dimensions or hashes, so `Option` is confined to EXIF (genuinely absent on
screenshots and exports). `photo::wire::ImageAnalysisRecord` flattens it with
`#[serde(flatten)]` before publishing.

Parquet shreds nested structs into leaf columns anyway, so nesting buys no
storage — while costing z-order support in `rewrite_data_files`, projection
pushdown in `iceberg-rust`/DataFusion, and reliable Connect schema evolution.

`phash_b0..b3` are the four 16-bit bands of `phash`. With a Hamming threshold of
3, the pigeonhole principle guarantees at least one band is identical, so the
near-duplicate join becomes four equality joins instead of a quadratic
`bit_count(a ^ b)` scan. Always derive them with `phash_bands()`.

### Tombstone caveat

A tombstone flattens to `None`, so the analysis keys are **omitted** rather than
emitted as `null`. With `value.converter.schemas.enable=false` the Connect
schema is inferred from the first record on the topic, so:

- keep `initialOffset: earliest` only if the first record is an analysis row, or
- prefer `schemas.enable=true` with a registered schema.

Analysis records always emit every top-level key, so once the schema is
established, later tombstones write `NULL` correctly.

If the sink moves to Avro, replace the three flattens with an explicit
conversion function: serde's `flatten` buffers into an untyped map and breaks
`apache-avro` logical-type resolution (`uuid`, `timestamp-micros`).

## Analysis worker

`POST /` accepts both payload shapes (dispatch is by shape, not CloudEvent
type):

- **`IngestTask`** from `image-ingest` → [`analyze::analyze_task`].
- **`Records[]`** from `photo-archive-app-data-put` → created objects are
  analysed, removed objects produce a tombstone keyed on `object_id`.

Each task is one OpenDAL read; the decode runs on `spawn_blocking` because a
50 MP demosaic is pure CPU. Order of operations:

1. `parse_exif` — tags plus the EXIF orientation flag.
2. `decode_and_measure` — RAW uses the camera's embedded preview (`rawler`,
   ~30 ms) and only falls back to a full demosaic when no preview exists. The
   orientation is applied **before** measuring, or a photo and its re-encoded
   copy hash differently.
3. `compute_hashes` — pHash (DCT + median) and dHash (gradient).
4. Publish to `image-analyzed`, then mark `ANALYZED`. The state machine never
   claims `ANALYZED` for a row that did not reach Kafka.

Non-retryable decode failures are published to `image-ingest-dlq` and marked
`FAILED`; the Trigger's small retry budget keeps a poison file from occupying a
pod.

## Implemented vs pending

Implemented: discovery/inventory, deterministic object and version identity, the
PostgreSQL schema and state machine, topic separation with validation,
dead-letter publishing, the analysis worker (`img-core`), the flattened
`ImageAnalysisRecord`, and the bucket-notification normaliser.

Pending:

1. **Iceberg + Spark manifests** — REST catalog, the Connect sink, and the
   nightly maintenance job (`rewrite_data_files` → `rewrite_manifests` →
   `expire_snapshots` → `remove_orphan_files`, in that order).
2. **Dedup run endpoint** — reads `media.dedup_candidates`, writes
   `cleanup_recommendations`.
3. **Cleanup executor** — deletes via S3; the resulting `ObjectRemoved`
   notification flips the row to `DELETED`.
4. **Preview aspect guard** — some cameras embed a cropped preview. Compare the
   preview's aspect ratio against the sensor dimensions and reject the preview
   (fall back to full demosaic) when they disagree; otherwise that file's hashes
   will not match its JPEG export.


## Scaling and concurrency

- `containerConcurrency: 2` — two in-flight decodes at roughly 400 MB peak each.
  The overlay patches set `minScale`/`maxScale` per environment and no longer
  replace the whole `scaling` map, so this value survives.
- `consumers: 32` on the KafkaSource is the adapter's fan-out, not a pod count.
- Broker `topicPartitions: 32` — the Broker is the second hop; leaving it at 3
  caps ingest throughput regardless of `maxScale`.
- `initialOffset: earliest` so a backfill published before the service scales up
  is still processed.

## Implemented vs pending

Implemented: discovery/inventory (`POST /api/v1/ingest`), deterministic ids,
the PostgreSQL schema and state machine, topic separation with validation,
dead-letter publishing, the analysis worker (`img-core`), the flattened
`ImageAnalysisRecord`, and the bucket-notification normaliser.

Pending:

1. **Iceberg + Spark manifests** — REST catalog, the Connect sink, the nightly
   maintenance job (`rewrite_data_files` → `rewrite_manifests` →
   `expire_snapshots` → `remove_orphan_files`, in that order).
2. **Dedup run endpoint** — reads `media.dedup_candidates`, writes
   `cleanup_recommendations`.
3. **Cleanup executor** — deletes via S3; the resulting `ObjectRemoved`
   notification flips the row to `DELETED`.
4. **Preview aspect guard** — some cameras embed a cropped preview. Compare the
   preview's aspect ratio against the sensor dimensions and reject the preview
   (fall back to full demosaic) when they disagree; otherwise that file's hashes
   will not match its JPEG export.

The chart's KafkaSource DLQ remains the `event_display` log sink. Undeliverable
*events* go there; undecodable *files* are published to `image-ingest-dlq` by
this service. Pointing the chart DLQ at a Kafka sink is a separate change.
