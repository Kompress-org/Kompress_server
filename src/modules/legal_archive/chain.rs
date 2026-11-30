//! The hash chain that links every archived record of a profile to the one
//! before it.
//!
//! Each row stores the version of the formula its `chain_sha256` was made
//! with, so records written under an older formula keep verifying after the
//! formula changes.

use serde_json::{Value, json};
use sqlx::PgConnection;
use tonic::Status;
use uuid::Uuid;

use crate::digest::sha256_hex;
use crate::tables_data::operations::row_versioning::canonical_json_bytes;

/// `prev` of the first record in a profile.
const GENESIS: &str = "GENESIS";

/// Which formula a row's `chain_sha256` was computed with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ChainVersion {
    /// Previous digest, content digest, kind and title.
    V1 = 1,
    /// Every stored field of the record except its search text.
    V2 = 2,
}

/// The formula new records are written with.
pub(crate) const CURRENT: ChainVersion = ChainVersion::V2;

impl ChainVersion {
    pub(crate) fn as_i16(self) -> i16 {
        self as i16
    }

    pub(crate) fn parse(version: i16) -> Result<Self, String> {
        match version {
            1 => Ok(Self::V1),
            2 => Ok(Self::V2),
            other => Err(format!("unknown chain version {other}")),
        }
    }
}

/// The fields of a record the chain digest covers.
pub(crate) struct Envelope<'a> {
    /// The `chain_sha256` of the record before, `None` for the first one.
    pub previous: Option<&'a str>,
    pub content_sha256: &'a str,
    pub kind: &'a str,
    pub title: &'a str,
    pub media_type: &'a str,
    pub byte_size: i64,
    pub source_table_id: Option<i64>,
    pub source_record_id: Option<i64>,
    pub metadata: &'a Value,
    pub archived_by: Option<Uuid>,
    /// Whole microseconds, as PostgreSQL stores it.
    pub archived_at: jiff::Timestamp,
    pub retain_until: Option<jiff::civil::Date>,
}

pub(crate) fn digest(version: ChainVersion, envelope: &Envelope<'_>) -> String {
    let previous = envelope.previous.unwrap_or(GENESIS);
    match version {
        ChainVersion::V1 => sha256_hex(
            format!(
                "{previous}|{}|{}|{}",
                envelope.content_sha256, envelope.kind, envelope.title
            )
            .as_bytes(),
        ),
        ChainVersion::V2 => {
            let payload = json!({
                "v": ChainVersion::V2.as_i16(),
                "prev": previous,
                "content_sha256": envelope.content_sha256,
                "kind": envelope.kind,
                "title": envelope.title,
                "media_type": envelope.media_type,
                "byte_size": envelope.byte_size,
                "source_table_id": envelope.source_table_id,
                "source_record_id": envelope.source_record_id,
                "archived_by": envelope.archived_by.map(|id| id.to_string()),
                "archived_at_us": envelope.archived_at.as_microsecond(),
                "retain_until": envelope.retain_until.map(|date| date.to_string()),
                "metadata": envelope.metadata,
            });
            sha256_hex(&canonical_json_bytes(&payload))
        }
    }
}

/// The outcome of checking a profile's chain.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChainReport {
    pub valid: bool,
    /// Records verified before the first broken one.
    pub verified_count: usize,
    pub broken_entry_id: Option<i64>,
    /// Why the broken record failed; empty for a valid chain.
    pub detail: String,
}

#[derive(sqlx::FromRow)]
struct ChainRow {
    id: i64,
    chain_version: i16,
    kind: String,
    title: String,
    media_type: String,
    content: Vec<u8>,
    content_sha256: String,
    byte_size: i64,
    source_table_id: Option<i64>,
    source_record_id: Option<i64>,
    metadata: Value,
    archived_by: Option<Uuid>,
    archived_at: jiff_sqlx::Timestamp,
    retain_until: Option<jiff_sqlx::Date>,
    prev_entry_sha256: Option<String>,
    chain_sha256: String,
}

impl ChainRow {
    /// Why this record does not continue the chain after `previous`.
    fn problem(&self, previous: Option<&str>) -> Option<String> {
        let version = match ChainVersion::parse(self.chain_version) {
            Ok(version) => version,
            Err(detail) => return Some(detail),
        };
        if sha256_hex(&self.content) != self.content_sha256 {
            return Some("content does not match its digest".into());
        }
        if usize::try_from(self.byte_size).ok() != Some(self.content.len()) {
            return Some("byte size does not match the content".into());
        }
        if self.prev_entry_sha256.as_deref() != previous {
            return Some("does not link to the record before it".into());
        }
        let envelope = Envelope {
            previous,
            content_sha256: &self.content_sha256,
            kind: &self.kind,
            title: &self.title,
            media_type: &self.media_type,
            byte_size: self.byte_size,
            source_table_id: self.source_table_id,
            source_record_id: self.source_record_id,
            metadata: &self.metadata,
            archived_by: self.archived_by,
            archived_at: self.archived_at.to_jiff(),
            retain_until: self.retain_until.map(jiff_sqlx::Date::to_jiff),
        };
        if digest(version, &envelope) != self.chain_sha256 {
            return Some("chain digest does not match the record".into());
        }
        None
    }
}

/// Checks every record of a profile in order and reports the first broken one.
pub async fn inspect_chain_on(
    conn: &mut PgConnection,
    schema_id: i64,
) -> Result<ChainReport, Status> {
    use futures::TryStreamExt;

    let mut entries = sqlx::query_as::<_, ChainRow>(
        "SELECT id, chain_version, kind, title, media_type, content, content_sha256, byte_size,
                source_table_id, source_record_id, metadata, archived_by, archived_at,
                retain_until, prev_entry_sha256, chain_sha256
         FROM legal_archive WHERE schema_id = $1 ORDER BY id ASC",
    )
    .bind(schema_id)
    .fetch(conn);
    let mut previous: Option<String> = None;
    let mut count = 0;
    while let Some(entry) = entries.try_next().await.map_err(crate::error::internal)? {
        if let Some(detail) = entry.problem(previous.as_deref()) {
            return Ok(ChainReport {
                valid: false,
                verified_count: count,
                broken_entry_id: Some(entry.id),
                detail,
            });
        }
        previous = Some(entry.chain_sha256);
        count += 1;
    }
    Ok(ChainReport {
        valid: true,
        verified_count: count,
        broken_entry_id: None,
        detail: String::new(),
    })
}

/// The number of records in a valid chain, or `DataLoss` naming the first
/// broken record.
pub async fn verify_chain_on(conn: &mut PgConnection, schema_id: i64) -> Result<usize, Status> {
    let report = inspect_chain_on(conn, schema_id).await?;
    if report.valid {
        return Ok(report.verified_count);
    }
    Err(Status::data_loss(format!(
        "Invalid legal archive chain at entry {}",
        report.broken_entry_id.unwrap_or_default()
    )))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(metadata: &Value) -> Envelope<'_> {
        Envelope {
            previous: Some("ab"),
            content_sha256: "cd",
            kind: "file",
            title: "Invoice",
            media_type: "text/plain",
            byte_size: 3,
            source_table_id: Some(1),
            source_record_id: Some(7),
            metadata,
            archived_by: Some(Uuid::nil()),
            archived_at: jiff::Timestamp::from_microsecond(1_732_990_000_123_456).unwrap(),
            retain_until: Some(jiff::civil::date(2036, 11, 30)),
        }
    }

    #[test]
    fn versions_round_trip_and_unknown_ones_are_rejected() {
        for version in [ChainVersion::V1, ChainVersion::V2] {
            assert_eq!(ChainVersion::parse(version.as_i16()).unwrap(), version);
        }
        assert!(ChainVersion::parse(0).is_err());
        assert!(ChainVersion::parse(3).is_err());
        assert_eq!(CURRENT, ChainVersion::V2);
    }

    /// Records written before versioning keep their digest.
    #[test]
    fn v1_is_the_legacy_formula() {
        let metadata = json!({ "a": 1 });
        let envelope = sample(&metadata);
        assert_eq!(
            digest(ChainVersion::V1, &envelope),
            sha256_hex(b"ab|cd|file|Invoice")
        );
        let genesis = Envelope {
            previous: None,
            ..sample(&metadata)
        };
        assert_eq!(
            digest(ChainVersion::V1, &genesis),
            sha256_hex(b"GENESIS|cd|file|Invoice")
        );
        // Fields outside the legacy formula do not change a V1 digest.
        let other = json!({ "a": 2 });
        let changed = Envelope {
            media_type: "application/pdf",
            retain_until: None,
            ..sample(&other)
        };
        assert_eq!(
            digest(ChainVersion::V1, &changed),
            digest(ChainVersion::V1, &envelope)
        );
    }

    #[test]
    fn v2_covers_every_field() {
        let metadata = json!({ "a": 1 });
        let other_metadata = json!({ "a": 2 });
        let base = digest(ChainVersion::V2, &sample(&metadata));
        assert_ne!(base, digest(ChainVersion::V1, &sample(&metadata)));
        let changes: Vec<(&str, Envelope<'_>)> = vec![
            (
                "previous",
                Envelope {
                    previous: Some("ff"),
                    ..sample(&metadata)
                },
            ),
            (
                "genesis",
                Envelope {
                    previous: None,
                    ..sample(&metadata)
                },
            ),
            (
                "content_sha256",
                Envelope {
                    content_sha256: "ce",
                    ..sample(&metadata)
                },
            ),
            (
                "kind",
                Envelope {
                    kind: "xml",
                    ..sample(&metadata)
                },
            ),
            (
                "title",
                Envelope {
                    title: "Invoice 2",
                    ..sample(&metadata)
                },
            ),
            (
                "media_type",
                Envelope {
                    media_type: "text/html",
                    ..sample(&metadata)
                },
            ),
            (
                "byte_size",
                Envelope {
                    byte_size: 4,
                    ..sample(&metadata)
                },
            ),
            (
                "source_table_id",
                Envelope {
                    source_table_id: Some(2),
                    ..sample(&metadata)
                },
            ),
            (
                "source_record_id",
                Envelope {
                    source_record_id: Some(8),
                    ..sample(&metadata)
                },
            ),
            (
                "source",
                Envelope {
                    source_table_id: None,
                    source_record_id: None,
                    ..sample(&metadata)
                },
            ),
            ("metadata", sample(&other_metadata)),
            (
                "archived_by",
                Envelope {
                    archived_by: Some(Uuid::max()),
                    ..sample(&metadata)
                },
            ),
            (
                "no archived_by",
                Envelope {
                    archived_by: None,
                    ..sample(&metadata)
                },
            ),
            (
                "archived_at",
                Envelope {
                    archived_at: jiff::Timestamp::from_microsecond(1_732_990_000_123_457).unwrap(),
                    ..sample(&metadata)
                },
            ),
            (
                "retain_until",
                Envelope {
                    retain_until: Some(jiff::civil::date(2036, 12, 1)),
                    ..sample(&metadata)
                },
            ),
            (
                "no retain_until",
                Envelope {
                    retain_until: None,
                    ..sample(&metadata)
                },
            ),
        ];
        for (field, envelope) in &changes {
            assert_ne!(digest(ChainVersion::V2, envelope), base, "{field}");
        }
    }

    #[test]
    fn v2_ignores_metadata_key_order() {
        let ordered: Value = serde_json::from_str(r#"{"a":1,"b":{"x":1,"y":2}}"#).unwrap();
        let shuffled: Value = serde_json::from_str(r#"{"b":{"y":2,"x":1},"a":1}"#).unwrap();
        assert_eq!(
            digest(ChainVersion::V2, &sample(&ordered)),
            digest(ChainVersion::V2, &sample(&shuffled))
        );
    }
}
