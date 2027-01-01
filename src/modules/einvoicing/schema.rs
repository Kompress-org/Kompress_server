//! Invoice status is live delivery metadata. No value is written to the invoice.
use crate::column_types::registry::ColumnTypeSpec;
use common::field_type::FieldType;
use common::proto::kompress::tables_data::{RecordDelivery, RecordLockState};

pub(super) const COLUMN_TYPES: &[ColumnTypeSpec] =
    &[ColumnTypeSpec::declarable(FieldType::EinvoiceStatus)
        .requiring_modules(&[super::ID])
        .projection_atomic()];

pub(crate) fn badge(lock: RecordLockState, state: RecordDelivery) -> RecordDelivery {
    if lock == RecordLockState::Unlocked || state == RecordDelivery::Tested {
        RecordDelivery::None
    } else {
        state
    }
}

fn label(lock: RecordLockState, state: RecordDelivery) -> &'static str {
    match badge(lock, state) {
        RecordDelivery::None | RecordDelivery::Tested => match lock {
            RecordLockState::Unlocked => "draft",
            RecordLockState::Locked => "locked",
            RecordLockState::Sealed | RecordLockState::Unspecified => "unknown",
        },
        RecordDelivery::Waiting => "sent",
        RecordDelivery::Delivered => "delivered",
        RecordDelivery::Accepted => "accepted",
        RecordDelivery::Undelivered => "undelivered",
        RecordDelivery::ReceiverRefused => "refused by buyer",
        RecordDelivery::Refused | RecordDelivery::NotSent => "refused",
        RecordDelivery::Unknown | RecordDelivery::SendAgain => "unknown",
    }
}

/// Compile the badge's labels into the read plan once. The stored document
/// (and every historical version) has a NULL placeholder for this field.
pub(crate) fn live_source(
    table: i64,
    schema: i64,
    physical: &str,
    columns: &[String],
    column: &str,
) -> String {
    use crate::catalog::shared::schema_qualifier::quote_identifier as quote;
    use RecordDelivery as D;
    use RecordLockState as L;
    let states = [
        D::Waiting,
        D::Delivered,
        D::Accepted,
        D::Undelivered,
        D::ReceiverRefused,
        D::Refused,
        D::Unknown,
    ];
    let cases = states
        .into_iter()
        .map(|state| format!("WHEN {} THEN '{}'", state as i32, label(L::Locked, state)))
        .collect::<Vec<_>>()
        .join(" ");
    let (draft, locked, unknown) = (
        label(L::Unlocked, D::None),
        label(L::Locked, D::None),
        label(L::Sealed, D::None),
    );
    let printed = super::printed::closed_sql(&schema.to_string(), &table.to_string(), "invoice.id");
    let status = format!(
        "(CASE WHEN invoice.freeze_state = 'open' THEN '{draft}'
               WHEN invoice.freeze_state = 'sealed' AND ({printed}
                    OR EXISTS (SELECT 1 FROM einvoicing_issues i
                               WHERE i.schema_id = {schema} AND i.source_table_id = {table} AND i.record_id = invoice.id))
                    THEN 'issued'
               ELSE CASE (
                   SELECT effective_delivery FROM einvoicing_current_delivery
                   WHERE schema_id = {schema} AND source_table_id = {table} AND record_id = invoice.id
                     AND NOT sandbox
                   ORDER BY id DESC LIMIT 1
               ) {cases}
                    ELSE CASE WHEN invoice.freeze_state = 'frozen' THEN '{locked}' ELSE '{unknown}' END END
          END)::TEXT"
    );
    let select = columns
        .iter()
        .map(|name| {
            let quoted = quote(name);
            if name == column {
                format!("{status} AS {quoted}")
            } else {
                format!("invoice.{quoted}")
            }
        })
        .collect::<Vec<_>>()
        .join(", ");
    format!("SELECT {select} FROM {physical} invoice")
}
