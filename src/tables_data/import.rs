//! Durable staging and atomic application of profile table-data imports.

mod apply;
pub(crate) mod link_matching;
mod staging;

pub(crate) use apply::{commit, import_row_failure};
pub(crate) use staging::{abort, begin, profile_for_actor, stage, staged_tables_for_actor};

/// Raised when a staged row could lose something in reading it. Version 2 kept
/// the reviewed revision of an accepted link inside the link, where it would now
/// be ignored. An import staged before is started again, nothing is saved yet.
const PHYSICAL_ROW_FORMAT: &[u8] = b"physical-columns-v3\0";

#[derive(Clone, Copy, Debug, PartialEq, Eq, sqlx::Type)]
#[sqlx(type_name = "text", rename_all = "snake_case", no_pg_array)]
enum ImportStatus {
    Staging,
    Committed,
}

fn encode_row(row: &common::proto::kompress::tables_data::TableDataImportRow) -> Vec<u8> {
    use prost::Message;
    let mut payload = PHYSICAL_ROW_FORMAT.to_vec();
    payload.extend(row.encode_to_vec());
    payload
}

fn decode_row(
    payload: &[u8],
) -> Result<common::proto::kompress::tables_data::TableDataImportRow, tonic::Status> {
    use prost::Message;
    let payload = payload.strip_prefix(PHYSICAL_ROW_FORMAT).ok_or_else(|| {
        crate::i18n::status(tonic::Code::FailedPrecondition, "server-3029fcc6a724")
    })?;
    common::proto::kompress::tables_data::TableDataImportRow::decode(payload).map_err(|error| {
        crate::error::internal(format!("Stored import row could not be decoded: {error}"))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message;

    #[test]
    fn staged_rows_preserve_explicit_reference_matching_modes() {
        use common::proto::kompress::tables_data::{ImportReferenceMatch, TableDataImportRow};
        for mode in [ImportReferenceMatch::Key, ImportReferenceMatch::Id] {
            let row = TableDataImportRow {
                reference_match: mode as i32,
                ..Default::default()
            };
            assert_eq!(
                decode_row(&encode_row(&row)).unwrap().reference_match,
                mode as i32
            );
        }
        assert!(ImportReferenceMatch::try_from(99).is_err());
    }

    #[test]
    fn stored_import_rows_require_the_physical_name_format() {
        let row = common::proto::kompress::tables_data::TableDataImportRow {
            data: common::cell_input::value_writes([(
                "1".to_string(),
                common::proto::kompress::common::CellValue {
                    kind: Some(common::proto::kompress::common::cell_value::Kind::Text(
                        "value".to_string(),
                    )),
                },
            )]),
            reference_match: common::proto::kompress::tables_data::ImportReferenceMatch::Key as i32,
            link_matches: Vec::new(),
        };
        assert_eq!(decode_row(&encode_row(&row)).unwrap(), row);
        assert_eq!(
            decode_row(&row.encode_to_vec()).unwrap_err().code(),
            tonic::Code::FailedPrecondition
        );
        let mut earlier = b"physical-columns-v2\0".to_vec();
        earlier.extend(row.encode_to_vec());
        assert_eq!(decode_row(&earlier).unwrap_err().code(), tonic::Code::FailedPrecondition);
    }
}
