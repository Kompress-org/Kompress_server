//! The bank accounts of a document the postman warned about and no person
//! confirmed. Nothing writes one into a new record by itself.

use std::collections::BTreeSet;

use common::proto::kompress::common::{provider_warning::Code as Warned, record_warning::Kind};
use common::proto::kompress::einvoicing::{ProviderApproval, ReceivedKind};
use digital_postman::WarningCode;
use sqlx::{PgConnection, Row};
use tonic::Status;

use super::super::received_list::details;
use super::super::{answers, received};
use crate::column_types::iban::plain_iban;

/// Without spaces and in capitals. iPoštár warns only once about a new account,
/// so its warning counts for every invoice of the same supplier, and so does the
/// confirmation of a person. What was rejected still warns, but confirms nothing.
pub(in crate::modules::einvoicing) async fn unconfirmed(
    connection: &mut PgConnection,
    inbox: i64,
) -> Result<BTreeSet<String>, Status> {
    const NAME: &str = "regexp_replace(received_search_fold(COALESCE(NULLIF(details.supplier_name, ''), inbox.supplier_name, '')), '[^[:alnum:]]', '', 'g')";
    let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
        "WITH own AS (
             SELECT inbox.id, inbox.schema_id, NULLIF(inbox.metadata ->> 'senderParticipantId', '') AS sender, {NAME} AS name
             FROM e_inbox inbox LEFT JOIN einvoicing_received_details details ON details.inbox_id = inbox.id WHERE inbox.id = $1
         ), telling AS (
             SELECT id FROM own
             UNION SELECT inbox.id FROM own JOIN e_inbox inbox ON inbox.schema_id = own.schema_id AND inbox.metadata ->> 'senderParticipantId' = own.sender
             LEFT JOIN einvoicing_received_details details ON details.inbox_id = inbox.id
             LEFT JOIN einvoicing_invoice_answers answers ON answers.inbox_id = inbox.id
             WHERE (inbox.metadata -> 'invoiceWarnings' @> $2 OR jsonb_path_exists(answers.journal, '$.entries[*].verified_ibans[*]')) AND {NAME} = own.name
         )
         SELECT inbox.id = $1 AS own, inbox.metadata, inbox.provider_approval, inbox.provider_updated_at, answers.journal,
                details.kind, details.ibans, CASE WHEN details.inbox_id IS NULL THEN inbox.xml END AS xml
         FROM telling JOIN e_inbox inbox ON inbox.id = telling.id
         LEFT JOIN einvoicing_received_details details ON details.inbox_id = inbox.id
         LEFT JOIN einvoicing_invoice_answers answers ON answers.inbox_id = inbox.id"
    )))
    .bind(inbox)
    .bind(serde_json::json!([{"code": WarningCode::IbanChanged}]))
    .fetch_all(connection)
    .await
    .map_err(crate::error::database)?;
    let mut own = BTreeSet::new();
    let (mut warned, mut confirmed) = (BTreeSet::new(), BTreeSet::new());
    for row in rows {
        let mut kind = row.get::<Option<i32>, _>("kind").unwrap_or_default();
        let mut ibans = row
            .get::<Option<Vec<String>>, _>("ibans")
            .unwrap_or_default();
        // Kept before there were details. They follow in the background.
        if let Some(xml) = row.get::<Option<String>, _>("xml") {
            let read = details::accounts(&xml);
            (kind, ibans) = (read.0.into(), read.1);
        }
        let own_row = row.get::<bool, _>("own");
        // On a self-billed document the account is our own.
        if kind == i32::from(ReceivedKind::SelfBilling) {
            if own_row {
                return Ok(own);
            }
            continue;
        }
        let ibans = ibans
            .iter()
            .map(|iban| plain_iban(iban))
            .collect::<BTreeSet<_>>();
        if own_row {
            own.clone_from(&ibans);
        }
        let changed = received::provider_warnings(&row.get("metadata"))
            .into_iter()
            .any(|warning| {
                matches!(&warning.kind, Some(Kind::ProviderWarning(warning)) if warning.code() == Warned::IbanChanged)
            });
        if changed {
            warned.extend(ibans);
        }
        if let Some((_, decision)) = answers::decision(&row)?
            && decision.approval() == ProviderApproval::Approved
        {
            confirmed.extend(decision.verified_ibans);
        }
    }
    own.retain(|iban| warned.contains(iban) && !confirmed.contains(iban));
    Ok(own)
}
