//! UBL names shared by the inbox and the outbound checks.
//! The received tables and XML mappings belong to the preset.

use crate::catalog::shared::table_source::{self, quote};
use common::field_type::FieldType;
use common::iso_money::{money_from_decimal, money_to_proto};
use common::proto::kompress::common::{RecordWarning, SimilarDocument, record_warning};
use sqlx::{PgConnection, Row};
use tonic::Status;

pub(super) const INVOICE_MAPPING: &str = "Peppol invoice (received)";

pub(super) const INVOICE: &str = "urn:oasis:names:specification:ubl:schema:xsd:Invoice-2";
pub(super) const CREDIT_NOTE: &str = "urn:oasis:names:specification:ubl:schema:xsd:CreditNote-2";
pub(super) const CAC: &str = "urn:oasis:names:specification:ubl:schema:xsd:CommonAggregateComponents-2";
pub(super) const CBC: &str = "urn:oasis:names:specification:ubl:schema:xsd:CommonBasicComponents-2";

/// The supplier's number of a received document, shown in the inbox even
/// when the document could not be imported.
pub(super) fn number(xml: &str) -> Option<String> {
    let document = crate::modules::xml::parse(xml).ok()?;
    super::ubl::Node(&document).value("ID").ok().map(str::to_owned)
}

/// Use the supplier and gross total from the original, including when no
/// import succeeded. A mismatched currency must never relabel the amount.
pub(super) fn header(xml: &str) -> (String, Option<common::proto::kompress::common::Money>) {
    let Ok(document) = crate::modules::xml::parse(xml) else { return Default::default() };
    let root = super::ubl::Node(&document);
    let seller = root.one(CAC, "AccountingSupplierParty").and_then(|seller| seller.one(CAC, "Party"))
        .and_then(|party| {
            party.one(CAC, "PartyLegalEntity").and_then(|entity| entity.value("RegistrationName"))
                .or_else(|_| party.one(CAC, "PartyName").and_then(|name| name.value("Name")))
        }).unwrap_or_default();
    let total = (|| {
        let amount = root.one(CAC, "LegalMonetaryTotal").ok()?.one(CBC, "TaxInclusiveAmount").ok()?;
        let (_, currency) = amount.0.attributes.iter()
            .find(|(name, _)| name.namespace.is_none() && name.local == "currencyID")?;
        if root.value("DocumentCurrencyCode").ok()? != currency.as_str() {
            return None;
        }
        let money = common::iso_money::money_from_strings(currency, amount.text().ok()?).ok()?;
        Some(money_to_proto(&money))
    })();
    (seller.to_owned(), total)
}

#[test]
fn original_supplier_and_total_keep_their_currency() {
    let xml = super::tests::database::FULL_INVOICE;
    let (supplier, amount) = header(&xml.replace(">135.30</cbc:TaxInclusiveAmount>", ">135.3</cbc:TaxInclusiveAmount>"));
    assert_eq!(supplier, "Seller s.r.o.");
    let amount = amount.unwrap();
    assert_eq!((amount.amount.as_str(), amount.currency.as_str()), ("135.30", "EUR"));
    assert!(header(&xml.replace("TaxInclusiveAmount currencyID=\"EUR\"", "TaxInclusiveAmount currencyID=\"USD\"")).1.is_none());
    assert_eq!(header("<Invoice/>"), Default::default());
}

/// A reviewer can read the source table without access to the inbox.
async fn readable(connection: &mut PgConnection, role: &str, table: i64) -> Result<bool, Status> {
    match crate::auth::rbac::authorize_catalogue_read_on(connection, role, table).await {
        Ok(()) => Ok(true),
        Err(error) if error.code() == tonic::Code::PermissionDenied => Ok(false),
        Err(error) => Err(error),
    }
}

pub(super) fn provider_warnings(metadata: &serde_json::Value) -> Vec<RecordWarning> {
    use common::proto::kompress::common::{ProviderWarning, provider_warning::Code};
    use digital_postman::{InvoiceWarning, WarningCode};
    metadata["invoiceWarnings"].as_array().into_iter().flatten()
        .filter_map(|row| serde_json::from_value::<InvoiceWarning>(row.clone()).ok())
        .map(|warning| {
            let (code, unknown_code) = match warning.code {
                WarningCode::IbanChanged => (Code::IbanChanged, String::new()),
                WarningCode::NewSupplier => (Code::NewSupplier, String::new()),
                WarningCode::SenderMismatch => (Code::SenderMismatch, String::new()),
                WarningCode::Unknown(value) => (Code::Unknown, value),
            };
            RecordWarning { kind: Some(record_warning::Kind::ProviderWarning(ProviderWarning {
                code: code.into(), message: warning.message, unknown_code,
            })) }
        }).collect()
}

/// Older installations have no display columns. Follow the mapping's column
/// identities even if the person has renamed the fields since importing it.
pub(super) async fn display_columns(connection: &mut PgConnection, table: i64) -> Result<Vec<i64>, Status> {
    let paths = ["cbc:ID", "cac:AccountingSupplierParty/cac:Party/cac:PartyLegalEntity/cbc:RegistrationName"];
    sqlx::query_scalar(
        "SELECT node.column_id
         FROM xml_mappings mapping JOIN xml_mapping_nodes node ON node.mapping_id = mapping.id
         WHERE mapping.table_id = $1 AND lower(mapping.name) = lower($2)
           AND node.path = ANY($3) AND node.column_id IS NOT NULL AND node.via_column_id IS NULL
         ORDER BY array_position($3::text[], node.path)",
    )
    .bind(table).bind(INVOICE_MAPPING).bind(&paths[..])
    .fetch_all(connection).await.map_err(crate::error::database)
}

/// Both received mappings write to the same header table. Use the mapping's
/// column identities so changing a column's display name does not change a match.
pub(super) async fn warnings(
    connection: &mut PgConnection,
    role: &str,
    table: i64,
    ids: &[i64],
) -> Result<Vec<(i64, RecordWarning)>, Status> {
    const NUMBER: &str = "cbc:ID";
    const SELLER: &str = "cac:AccountingSupplierParty/cac:Party/cbc:EndpointID";
    const SCHEME: &str = "cac:AccountingSupplierParty/cac:Party/cbc:EndpointID/@schemeID";
    const TOTAL: &str = "cac:LegalMonetaryTotal/cbc:TaxInclusiveAmount";
    let fields = sqlx::query_as::<_, (String, i64)>(
        "SELECT node.path, node.column_id
         FROM xml_mappings mapping JOIN xml_mapping_nodes node ON node.mapping_id = mapping.id
         WHERE mapping.table_id = $1 AND lower(mapping.name) = lower($2)
           AND node.path = ANY($3) AND node.column_id IS NOT NULL AND node.via_column_id IS NULL",
    )
    .bind(table).bind(INVOICE_MAPPING).bind(&[NUMBER, SELLER, SCHEME, TOTAL][..])
    .fetch_all(&mut *connection).await.map_err(crate::error::database)?;
    if fields.is_empty() || !readable(connection, role, table).await? {
        return Ok(Vec::new());
    }
    let columns = crate::catalog::repo::columns::by_table(&mut *connection, table).await?;
    let column = |path: &str, kind: FieldType| {
        let (_, id) = fields.iter().find(|(key, _)| key == path)?;
        columns.iter().find(|c| c.id == *id && c.field_type == kind)
    };
    let text = |path: &str| column(path, FieldType::Text).map(|c| quote(&c.physical_name));
    let (Some(number), Some(seller), Some(scheme)) = (text(NUMBER), text(SELLER), text(SCHEME)) else {
        return Ok(Vec::new());
    };
    let total = if let Some(amount) = column(TOTAL, FieldType::Money)
        && let Some(currency) = &amount.currency_column
    {
        format!("other.{}, other.{}", quote(&amount.physical_name), quote(currency))
    } else {
        "NULL::numeric, NULL::text".to_owned()
    };
    let source = table_source::load(&mut *connection, table).await?;
    let inbox = crate::catalog::repo::tables::id_in_schema(&mut *connection, source.schema_id, super::RECEIVED_TABLE)
        .await.map_err(crate::error::database)?;
    let show_date = match inbox {
        Some(id) => readable(connection, role, id).await?,
        None => false,
    };
    let mut warnings = Vec::new();
    if show_date {
        let rows = sqlx::query(
            "SELECT kept.record_id, inbox.metadata, inbox.provider_approval, answers.journal
             FROM xml_imports kept JOIN e_inbox inbox ON inbox.import_id = kept.id
             LEFT JOIN einvoicing_invoice_answers answers ON answers.inbox_id = inbox.id
             WHERE kept.schema_id = $1 AND inbox.schema_id = $1 AND kept.table_id = $2
               AND kept.record_id = ANY($3)",
        ).bind(source.schema_id).bind(table).bind(ids)
        .fetch_all(&mut *connection).await.map_err(crate::error::database)?;
        for row in rows {
            let id = row.get("record_id");
            warnings.extend(provider_warnings(&row.get("metadata")).into_iter().map(|warning| (id, warning)));
            if super::answers::rejected(&row)? {
                warnings.push((id, RecordWarning {
                    kind: Some(record_warning::Kind::RejectedDocument(Default::default())),
                }));
            }
        }
    }
    // Fetch the page by primary key, then match the whole page in one pass.
    // The uncorrelated EXISTS guards skip import and inbox reads on empty sets.
    let relation = source.read_sql();
    let sql = format!(
        "WITH page AS MATERIALIZED (
             SELECT id, NULLIF(lower(btrim({scheme})), '') AS scheme,
                    NULLIF(lower(btrim({seller})), '') AS seller,
                    NULLIF(lower(btrim({number})), '') AS number
             FROM {relation}
             WHERE id = ANY($1) AND NOT deleted
         ), matches (source_id, record_id, number, amount, currency) AS MATERIALIZED (
             SELECT page.id, other.id, other.{number}, {total}
             FROM page JOIN {relation} other
               ON lower(btrim(other.{scheme})) = page.scheme
              AND lower(btrim(other.{seller})) = page.seller
              AND lower(btrim(other.{number})) = page.number
             WHERE NOT other.deleted AND other.id <> page.id
         ), imports AS MATERIALIZED (
             SELECT id, record_id FROM xml_imports
             WHERE $3 AND table_id = $2 AND schema_id = $4
               AND EXISTS (SELECT 1 FROM matches)
               AND record_id IN (SELECT record_id FROM matches)
         ), receipts AS MATERIALIZED (
             SELECT kept.record_id, inbox.received_at
             FROM imports kept JOIN e_inbox inbox ON inbox.import_id = kept.id
             WHERE inbox.schema_id = $4 AND EXISTS (SELECT 1 FROM imports)
         )
         SELECT doc.source_id, doc.record_id, doc.number, doc.amount, doc.currency, receipt.received_at
         FROM matches doc LEFT JOIN receipts receipt ON receipt.record_id = doc.record_id
         ORDER BY doc.source_id, doc.record_id DESC"
    );
    type Match = (i64, i64, String, Option<rust_decimal::Decimal>, Option<String>, Option<jiff_sqlx::Timestamp>);
    let rows = sqlx::query_as::<_, Match>(sqlx::AssertSqlSafe(sql))
        .bind(ids).bind(table).bind(show_date).bind(source.schema_id)
        .fetch_all(connection).await.map_err(crate::error::database)?;
    warnings.extend(rows.into_iter().map(|(id, record_id, number, amount, currency, received)| {
        let total = amount.zip(currency)
            .and_then(|(value, currency)| money_from_decimal(value, &currency).ok())
            .map(|value| money_to_proto(&value));
        let other = SimilarDocument {
            record_id,
            table_name: source.relation.clone(),
            number: number.trim().to_owned(),
            received_at: received.map(|at| at.to_jiff().to_string()),
            total,
        };
        (id, RecordWarning { kind: Some(record_warning::Kind::SimilarDocument(other)) })
    }));
    Ok(warnings)
}
