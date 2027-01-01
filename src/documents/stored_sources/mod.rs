//! The records a document was made from, as its snapshots and its archive entry
//! keep them. SQL finds the documents of a record by these keys, also through an
//! index, so a renamed field of the contract would hide them without an error.

#[cfg(test)]
mod tests;

use common::proto::kompress::document_data::{SourceLink, SourcePath, SourceRecord};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Serialize, Deserialize)]
struct StoredSource {
    profile_name: String,
    table_name: String,
    #[serde(rename = "table_def_id")]
    table_id: i64,
    record_id: i64,
    member_index: Option<u32>,
    via: Option<StoredPath>,
}

#[derive(Serialize, Deserialize)]
struct StoredPath {
    origin_index: u32,
    links: Vec<StoredLink>,
    source_revision: i64,
    movement_digest: Vec<u8>,
}

#[derive(Serialize, Deserialize)]
struct StoredLink {
    column_id: i64,
    column_name: String,
}

pub(crate) fn to_json(sources: &[SourceRecord]) -> serde_json::Result<Value> {
    serde_json::to_value(sources.iter().map(StoredSource::from).collect::<Vec<_>>())
}

pub(crate) fn from_json(sources: Value) -> serde_json::Result<Vec<SourceRecord>> {
    let sources: Vec<StoredSource> = serde_json::from_value(sources)?;
    Ok(sources.into_iter().map(SourceRecord::from).collect())
}

impl From<&SourceRecord> for StoredSource {
    fn from(value: &SourceRecord) -> Self {
        Self {
            profile_name: value.profile_name.clone(),
            table_name: value.table_name.clone(),
            table_id: value.table_def_id,
            record_id: value.record_id,
            member_index: value.member_index,
            via: value.via.as_ref().map(|path| StoredPath {
                origin_index: path.origin_index,
                links: path
                    .links
                    .iter()
                    .map(|link| StoredLink { column_id: link.column_id, column_name: link.column_name.clone() })
                    .collect(),
                source_revision: path.source_revision,
                movement_digest: path.movement_digest.clone(),
            }),
        }
    }
}

impl From<StoredSource> for SourceRecord {
    fn from(value: StoredSource) -> Self {
        Self {
            profile_name: value.profile_name,
            table_name: value.table_name,
            table_def_id: value.table_id,
            record_id: value.record_id,
            member_index: value.member_index,
            via: value.via.map(|path| SourcePath {
                origin_index: path.origin_index,
                links: path
                    .links
                    .into_iter()
                    .map(|link| SourceLink { column_id: link.column_id, column_name: link.column_name })
                    .collect(),
                source_revision: path.source_revision,
                movement_digest: path.movement_digest,
            }),
        }
    }
}
