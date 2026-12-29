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
    /// Every stored field of the record except its search text.
    V1 = 1,
}

/// The formula new records are written with.
pub(crate) const CURRENT: ChainVersion = ChainVersion::V1;

impl ChainVersion {
    pub(crate) fn as_i16(self) -> i16 {
        self as i16
    }

    pub(crate) fn parse(version: i16) -> Result<Self, String> {
        match version {
            1 => Ok(Self::V1),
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
        ChainVersion::V1 => {
            let payload = json!({
                "v": ChainVersion::V1.as_i16(),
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

#[derive(sqlx::FromRow, PartialEq)]
pub(super) struct ChainRow {
    pub(super) id: i64,
    pub(super) schema_id: i64,
    pub(super) chain_version: i16,
    pub(super) kind: String,
    pub(super) title: String,
    pub(super) media_type: String,
    pub(super) content: Option<Vec<u8>>,
    pub(super) content_sha256: String,
    pub(super) byte_size: i64,
    pub(super) search_text: String,
    pub(super) source_table_id: Option<i64>,
    pub(super) source_record_id: Option<i64>,
    pub(super) metadata: Value,
    pub(super) metadata_text: String,
    pub(super) archived_by: Option<Uuid>,
    pub(super) archived_at: jiff_sqlx::Timestamp,
    pub(super) retain_until: Option<jiff_sqlx::Date>,
    pub(super) prev_entry_sha256: Option<String>,
    pub(super) chain_sha256: String,
}

impl ChainRow {
    /// Why this record does not continue the chain after `previous`.
    pub(super) fn problem(&self, previous: Option<&str>) -> Option<String> {
        let version = match ChainVersion::parse(self.chain_version) {
            Ok(version) => version,
            Err(detail) => return Some(detail),
        };
        let Some(content) = &self.content else {
            return Some("record is missing from both the archive and the queue".into());
        };
        if sha256_hex(content) != self.content_sha256 {
            return Some("content does not match its digest".into());
        }
        if usize::try_from(self.byte_size).ok() != Some(content.len()) {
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

impl ChainReport {
    fn broken(verified_count: usize, id: i64, detail: impl Into<String>) -> Self {
        Self {
            valid: false,
            verified_count,
            broken_entry_id: Some(id),
            detail: detail.into(),
        }
    }
}

/// Read the index snapshot first. Each row either has pending bytes there or
/// already had a committed archive copy when the index query began. Both can
/// exist while a transfer is finishing. Compare the two ordered streams so
/// verification keeps only one pair of records in memory. Use READ COMMITTED
/// so the last lookup can see appends that reached the archive in the meantime.
pub async fn inspect_chain_on(
    conn: &mut PgConnection,
    schema_id: i64,
    archive: Option<&sqlx::PgPool>,
) -> Result<ChainReport, Status> {
    use futures::{StreamExt, TryStreamExt};

    let mut entries = sqlx::query_as::<_, ChainRow>(
        "SELECT entry.*, entry.metadata::text AS metadata_text, pending.content
         FROM legal_archive entry
         LEFT JOIN legal_archive_pending pending ON pending.id = entry.id
         WHERE entry.schema_id = $1 ORDER BY entry.id",
    )
    .bind(schema_id)
    .fetch(&mut *conn);
    // Both streams are lazy. Poll the index first even when it is empty.
    let mut copies = match archive {
        Some(pool) => sqlx::query_as::<_, ChainRow>(
            "SELECT *, metadata::text AS metadata_text FROM legal_archive
             WHERE schema_id = $1 ORDER BY id",
        )
        .bind(schema_id)
        .fetch(pool),
        None => futures::stream::empty().boxed(),
    }
    .fuse();
    let mut previous: Option<String> = None;
    let mut count = 0;
    while let Some(mut entry) = entries.try_next().await.map_err(crate::error::internal)? {
        if let Some(mut copy) = copies.try_next().await.map_err(super::archive_read_error)? {
            if copy.id != entry.id {
                return Ok(ChainReport::broken(
                    count,
                    copy.id.min(entry.id),
                    "archive and index are out of sequence",
                ));
            }
            let content = copy.content.take();
            let pending = entry.content.take();
            if copy != entry || (pending.is_some() && pending != content) {
                return Ok(ChainReport::broken(count, entry.id, "archive and index disagree"));
            }
            entry.content = content;
        }
        if let Some(detail) = entry.problem(previous.as_deref()) {
            return Ok(ChainReport::broken(count, entry.id, detail));
        }
        previous = Some(entry.chain_sha256);
        count += 1;
    }
    drop(entries);
    if let Some(first) = copies.try_next().await.map_err(super::archive_read_error)? {
        // Check every late copy against a fresh snapshot. Only the original
        // index snapshot contributes to the verified count.
        let mut appended = sqlx::query_as::<_, (i64, String)>(
            "SELECT id, chain_sha256 FROM legal_archive
             WHERE schema_id = $1 AND id >= $2 ORDER BY id",
        )
        .bind(schema_id)
        .bind(first.id)
        .fetch(conn);
        let mut next = Some(first);
        while let Some(extra) = next {
            let indexed = appended.try_next().await.map_err(crate::error::internal)?;
            if indexed != Some((extra.id, extra.chain_sha256)) {
                return Ok(ChainReport::broken(count, extra.id, "archive record missing from index"));
            }
            next = copies.try_next().await.map_err(super::archive_read_error)?;
        }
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
pub async fn verify_chain_on(
    conn: &mut PgConnection,
    schema_id: i64,
    archive: Option<&sqlx::PgPool>,
) -> Result<usize, Status> {
    let report = inspect_chain_on(conn, schema_id, archive).await?;
    if report.valid {
        return Ok(report.verified_count);
    }
    Err(crate::i18n::status_args(
        tonic::Code::DataLoss,
        "server-template-18101ec55d72",
        &[("v0", format!("{}", report.broken_entry_id.unwrap_or_default()))],
    ))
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
        assert_eq!(
            ChainVersion::parse(ChainVersion::V1.as_i16()).unwrap(),
            ChainVersion::V1
        );
        assert!(ChainVersion::parse(0).is_err());
        assert!(ChainVersion::parse(2).is_err());
        assert_eq!(CURRENT, ChainVersion::V1);
    }

    #[test]
    fn digest_covers_every_field() {
        let metadata = json!({ "a": 1 });
        let other_metadata = json!({ "a": 2 });
        let base = digest(ChainVersion::V1, &sample(&metadata));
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
            assert_ne!(digest(ChainVersion::V1, envelope), base, "{field}");
        }
    }

    #[test]
    fn digest_ignores_metadata_key_order() {
        let ordered: Value = serde_json::from_str(r#"{"a":1,"b":{"x":1,"y":2}}"#).unwrap();
        let shuffled: Value = serde_json::from_str(r#"{"b":{"y":2,"x":1},"a":1}"#).unwrap();
        assert_eq!(
            digest(ChainVersion::V1, &sample(&ordered)),
            digest(ChainVersion::V1, &sample(&shuffled))
        );
    }
}
