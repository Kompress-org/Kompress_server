//! UBL names shared by the inbox and the outbound checks.
//! The received tables and XML mappings belong to the preset.

use crate::catalog::shared::table_source::{self, quote};
use common::field_type::FieldType;
use common::iso_money::{money_from_decimal, money_to_proto};
use common::proto::kompress::common::{RecordWarning, SimilarDocument, record_warning};
use sqlx::PgConnection;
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

/// A reviewer can read the source table without access to the inbox.
async fn readable(connection: &mut PgConnection, role: &str, table: i64) -> Result<bool, Status> {
    match crate::auth::rbac::authorize_catalogue_read_on(connection, role, table).await {
        Ok(()) => Ok(true),
        Err(error) if error.code() == tonic::Code::PermissionDenied => Ok(false),
        Err(error) => Err(error),
    }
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
    // Compare the entire live table, including other channels and manual
    // imports. Only the rows for which we return warnings are paginated.
    let relation = source.read_sql();
    let sql = format!(
        "SELECT doc.id, other.id, other.{number}, {total}, receipt.received_at
         FROM {relation} doc JOIN {relation} other
           ON other.id <> doc.id AND NOT other.deleted
          AND other.{seller} = doc.{seller} AND other.{scheme} = doc.{scheme}
          AND lower(btrim(other.{number})) = lower(btrim(doc.{number}))
         LEFT JOIN (
             SELECT kept.record_id, inbox.received_at
             FROM xml_imports kept JOIN e_inbox inbox ON inbox.import_id = kept.id
             WHERE $3 AND kept.table_id = $2 AND inbox.schema_id = kept.schema_id
         ) receipt ON receipt.record_id = other.id
         WHERE doc.id = ANY($1) AND NOT doc.deleted AND btrim(doc.{number}) <> ''
           AND doc.{seller} <> '' AND doc.{scheme} <> ''
         ORDER BY doc.id, other.id DESC"
    );
    type Match = (i64, i64, String, Option<rust_decimal::Decimal>, Option<String>, Option<jiff_sqlx::Timestamp>);
    let rows = sqlx::query_as::<_, Match>(sqlx::AssertSqlSafe(sql))
        .bind(ids).bind(table).bind(show_date)
        .fetch_all(connection).await.map_err(crate::error::database)?;
    Ok(rows.into_iter().map(|(id, record_id, number, amount, currency, received)| {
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
    }).collect())
}
