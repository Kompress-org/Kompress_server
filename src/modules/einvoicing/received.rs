//! UBL names shared by the inbox and the outbound checks.
//! The received tables and XML mappings belong to the preset.

use crate::catalog::shared::table_source::{self, quote};
use common::field_type::FieldType;
use common::iso_money::{IsoMoney, money_from_decimal, money_from_strings, money_to_proto};
use common::proto::kompress::common::{Money, RecordWarning, SimilarDocument, record_warning};
use sqlx::{PgConnection, Row};
use tonic::Status;

pub(super) const INVOICE_MAPPING: &str = "Peppol invoice (received)";

pub(super) const INVOICE: &str = "urn:oasis:names:specification:ubl:schema:xsd:Invoice-2";
pub(super) const CREDIT_NOTE: &str = "urn:oasis:names:specification:ubl:schema:xsd:CreditNote-2";
pub(super) const CAC: &str = "urn:oasis:names:specification:ubl:schema:xsd:CommonAggregateComponents-2";
pub(super) const CBC: &str = "urn:oasis:names:specification:ubl:schema:xsd:CommonBasicComponents-2";

const SELLER_NAME: &str = "cac:AccountingSupplierParty/cac:Party/cac:PartyLegalEntity/cbc:RegistrationName";
const TOTAL: &str = "cac:LegalMonetaryTotal/cbc:TaxInclusiveAmount";

#[derive(Default)]
pub(super) struct Header {
    pub number: Option<String>,
    /// Who we deal with. On a self-billed document that is the customer.
    pub supplier: String,
    pub total: Option<IsoMoney>,
}

/// Issued by the customer in our name, so the supplier in it is our own firm.
pub(super) fn self_billed(document: &crate::modules::xml::XmlElement) -> bool {
    use super::presets::DocumentType;
    matches!(DocumentType::of(document), Some(DocumentType::SelfBilledInvoice
        | DocumentType::SelfBilledDebitNote | DocumentType::SelfBilledCreditNote))
}

/// Read all three fields together when keeping the original, before an
/// import can fail. The stored amount keeps the supplier's decimal scale.
pub(super) fn header(xml: &str) -> Header {
    let Ok(document) = crate::modules::xml::parse(xml) else { return Header::default() };
    let root = super::ubl::Node(&document);
    let other = if self_billed(&document) { "AccountingCustomerParty" } else { "AccountingSupplierParty" };
    let supplier = root.one(CAC, other).and_then(|side| side.one(CAC, "Party"))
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
        money_from_strings(currency, amount.text().ok()?).ok()
    })();
    Header {
        number: root.value("ID").ok().map(str::to_owned),
        supplier: supplier.to_owned(),
        total,
    }
}

pub(super) fn stored_total(amount: Option<rust_decimal::Decimal>, currency: Option<String>) -> Option<Money> {
    let money = money_from_decimal(amount?, &currency?).ok()?;
    Some(money_to_proto(&money))
}

#[test]
fn original_supplier_and_total_keep_their_currency() {
    let xml = super::tests::database::FULL_INVOICE;
    let fields = header(&xml.replace(">135.30</cbc:TaxInclusiveAmount>", ">135.3</cbc:TaxInclusiveAmount>"));
    assert_eq!(fields.number.as_deref(), Some("INV-7"));
    assert_eq!(fields.supplier, "Seller s.r.o.");
    let money = fields.total.unwrap();
    assert_eq!(money.amount().scale(), 1);
    let amount = stored_total(Some(*money.amount()), Some(money.currency().iso_alpha_code.into())).unwrap();
    assert_eq!((amount.amount.as_str(), amount.currency.as_str()), ("135.30", "EUR"));
    assert!(stored_total(Some(*money.amount()), None).is_none());
    assert!(header(&xml.replace("TaxInclusiveAmount currencyID=\"EUR\"", "TaxInclusiveAmount currencyID=\"USD\"")).total.is_none());
    let missing = header("<Invoice/>");
    assert!(missing.number.is_none() && missing.supplier.is_empty() && missing.total.is_none());
}

#[test]
fn a_self_billed_document_names_the_customer_and_not_our_own_firm() {
    use super::tests::database::{FULL_CREDIT_NOTE, FULL_INVOICE};
    let own = |xml: &str| xml.replace("poacc:billing:", "poacc:selfbilling:");
    for (xml, code) in [(FULL_INVOICE, "389"), (FULL_INVOICE, "527"), (FULL_CREDIT_NOTE, "261")] {
        let coded = xml.replace("TypeCode>380<", &format!("TypeCode>{code}<")).replace("TypeCode>381<", &format!("TypeCode>{code}<"));
        assert_eq!(header(&own(&coded)).supplier, "Buyer a.s.", "{code}");
        // The code alone does not tell who issued it.
        assert_eq!(header(&coded).supplier, "Seller s.r.o.", "{code}");
    }
}

/// A reviewer can read the source table without access to the inbox.
async fn readable(connection: &mut PgConnection, role: &str, table: i64) -> Result<bool, Status> {
    match crate::auth::rbac::authorize_catalogue_read_on(connection, role, table).await {
        Ok(()) => Ok(true),
        Err(error) if error.code() == tonic::Code::PermissionDenied => Ok(false),
        Err(error) => Err(error),
    }
}

pub(super) async fn inbox_readable(connection: &mut PgConnection, role: &str, schema: i64) -> Result<bool, Status> {
    let inbox = crate::catalog::repo::tables::id_in_schema(&mut *connection, schema, super::RECEIVED_TABLE)
        .await.map_err(crate::error::database)?;
    match inbox {
        Some(id) => readable(connection, role, id).await,
        None => Ok(false),
    }
}

/// The provider's receipt is day zero. For older imports the network
/// evidence may be the only original timestamp still available.
pub(super) fn receipt_time(metadata: &serde_json::Value) -> Option<jiff::Timestamp> {
    [&metadata["receivedAt"], &metadata["evidence"]["transmission"]["received_at"]]
        .into_iter().find_map(|value| value.as_str()?.parse().ok())
}

pub(super) fn provider_warnings(metadata: &serde_json::Value) -> Vec<RecordWarning> {
    use common::proto::kompress::common::{ProviderWarning, provider_warning::Code};
    use digital_postman::{InvoiceWarning, WarningCode};
    let mut warnings: Vec<_> = metadata["invoiceWarnings"].as_array().into_iter().flatten()
        .filter_map(|row| serde_json::from_value::<InvoiceWarning>(row.clone()).ok()).collect();
    if metadata["senderMismatch"].as_bool() == Some(true)
        && !warnings.iter().any(|warning| warning.code == WarningCode::SenderMismatch)
    {
        warnings.push(InvoiceWarning { code: WarningCode::SenderMismatch, message: String::new() });
    }
    warnings.into_iter()
        .map(|warning| {
            let (code, unknown_code) = match warning.code {
                WarningCode::IbanChanged => (Code::IbanChanged, String::new()),
                WarningCode::NewSupplier => (Code::NewSupplier, String::new()),
                WarningCode::SenderMismatch => (Code::SenderMismatch, String::new()),
                WarningCode::Unknown(value) => (Code::Unknown, value),
            };
            RecordWarning { kind: Some(record_warning::Kind::ProviderWarning(ProviderWarning {
                severity: match code {
                    Code::IbanChanged | Code::SenderMismatch | Code::NewSupplier =>
                        common::proto::kompress::common::provider_warning::Severity::Warning,
                    Code::Unknown => common::proto::kompress::common::provider_warning::Severity::Information,
                }.into(),
                code: code.into(), message: warning.message, unknown_code,
            })) }
        }).collect()
}

/// Older installations have no display columns. Follow the mapping's column
/// identities even if the person has renamed the fields since importing it.
pub(super) async fn display_columns(connection: &mut PgConnection, table: i64) -> Result<Vec<i64>, Status> {
    let paths = ["cbc:ID", SELLER_NAME];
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

/// Receipts kept before the snapshot was introduced may already have the
/// two values in an imported record. Read only visible columns, once per table.
pub(super) async fn imported_headers(
    connection: &mut PgConnection,
    role: &str,
    table: i64,
    ids: &[i64],
) -> Result<std::collections::BTreeMap<i64, (String, Option<Money>)>, Status> {
    let mut headers = std::collections::BTreeMap::new();
    if ids.is_empty() || !readable(connection, role, table).await? {
        return Ok(headers);
    }
    let fields = mapped_fields(connection, table, &[SELLER_NAME, TOTAL]).await?;
    if fields.is_empty() {
        return Ok(headers);
    }
    let source = table_source::load(&mut *connection, table).await?;
    let modules = crate::capabilities::for_table_on(connection, table).await?;
    let mut seller = "NULL::text".to_owned();
    let mut total = "NULL::numeric, NULL::text".to_owned();
    for column in crate::catalog::repo::columns::by_table(&mut *connection, table).await? {
        let Some((path, _)) = fields.iter().find(|(_, id)| *id == column.id) else { continue };
        if !modules.column_visible(&crate::capabilities::ColumnPresentationContext {
            table_name: &source.relation,
            physical_name: &column.physical_name,
            public_name: &column.display_name,
            logical_type: Some(&column.field_type),
        })? {
            continue;
        }
        let name = quote(&column.physical_name);
        if path == SELLER_NAME && column.field_type == FieldType::Text {
            seller = name;
        } else if path == TOTAL && column.field_type == FieldType::Money
            && let Some(currency) = &column.currency_column
        {
            total = format!("{name}, {}", quote(currency));
        }
    }
    let sql = format!("SELECT id, {seller}, {total} FROM {} WHERE id = ANY($1) AND NOT deleted", source.read_sql());
    type Row = (i64, Option<String>, Option<rust_decimal::Decimal>, Option<String>);
    let rows = sqlx::query_as::<_, Row>(sqlx::AssertSqlSafe(sql))
        .bind(ids).fetch_all(connection).await.map_err(crate::error::database)?;
    for (id, name, amount, currency) in rows {
        headers.insert(id, (name.unwrap_or_default(), stored_total(amount, currency)));
    }
    Ok(headers)
}

pub(crate) async fn mapped_fields(
    connection: &mut PgConnection,
    table: i64,
    paths: &[&str],
) -> Result<Vec<(String, i64)>, Status> {
    sqlx::query_as(
        "SELECT node.path, node.column_id
         FROM xml_mappings mapping JOIN xml_mapping_nodes node ON node.mapping_id = mapping.id
         WHERE mapping.table_id = $1 AND lower(mapping.name) = lower($2)
           AND node.path = ANY($3) AND node.column_id IS NOT NULL AND node.via_column_id IS NULL",
    )
    .bind(table).bind(INVOICE_MAPPING).bind(paths)
    .fetch_all(connection).await.map_err(crate::error::database)
}

/// Check the inbox independently of the reviewer's access to provider details.
/// An account may be flagged on an earlier document from this supplier.
pub(crate) async fn supplier_account_allowed(
    connection: &mut PgConnection,
    table: i64,
    record: i64,
    iban: &str,
) -> Result<bool, Status> {
    let rows = sqlx::query(
        "SELECT inbox.id, inbox.metadata, inbox.provider_approval, inbox.provider_updated_at, answers.journal
         FROM xml_imports kept JOIN e_inbox inbox ON inbox.import_id = kept.id AND inbox.schema_id = kept.schema_id
         LEFT JOIN einvoicing_invoice_answers answers ON answers.inbox_id = inbox.id
         WHERE kept.table_id = $1 AND kept.record_id = $2",
    )
    .bind(table).bind(record)
    .fetch_all(&mut *connection).await.map_err(crate::error::database)?;
    for row in rows {
        if !provider_warnings(&row.get("metadata")).is_empty() || super::answers::rejected(&row)?
            || super::checklist::unconfirmed(connection, row.get("id")).await?.contains(iban)
        {
            return Ok(false);
        }
    }
    Ok(true)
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
    let source = table_source::load(&mut *connection, table).await?;
    let can_read_inbox = inbox_readable(connection, role, source.schema_id).await?;
    let mut warnings = Vec::new();
    if can_read_inbox {
        let rows = sqlx::query(
            "SELECT kept.record_id, inbox.metadata, inbox.provider_approval, inbox.provider_updated_at, answers.journal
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
    // Only the comparison with other invoices depends on the current XML mapping.
    let fields = mapped_fields(connection, table, &[NUMBER, SELLER, SCHEME, TOTAL]).await?;
    if fields.is_empty() || !readable(connection, role, table).await? {
        return Ok(warnings);
    }
    let columns = crate::catalog::repo::columns::by_table(&mut *connection, table).await?;
    let column = |path: &str, kind: FieldType| {
        let (_, id) = fields.iter().find(|(key, _)| key == path)?;
        columns.iter().find(|c| c.id == *id && c.field_type == kind)
    };
    let text = |path: &str| column(path, FieldType::Text).map(|c| quote(&c.physical_name));
    let (Some(number), Some(seller), Some(scheme)) = (text(NUMBER), text(SELLER), text(SCHEME)) else {
        return Ok(warnings);
    };
    let total = if let Some(amount) = column(TOTAL, FieldType::Money)
        && let Some(currency) = &amount.currency_column
    {
        format!("other.{}, other.{}", quote(&amount.physical_name), quote(currency))
    } else {
        "NULL::numeric, NULL::text".to_owned()
    };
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
             SELECT kept.record_id, COALESCE(details.received_at, inbox.received_at) AS received_at
             FROM imports kept JOIN e_inbox inbox ON inbox.import_id = kept.id
             LEFT JOIN einvoicing_received_details details ON details.inbox_id = inbox.id
             WHERE inbox.schema_id = $4 AND EXISTS (SELECT 1 FROM imports)
         )
         SELECT doc.source_id, doc.record_id, doc.number, doc.amount, doc.currency, receipt.received_at
         FROM matches doc LEFT JOIN receipts receipt ON receipt.record_id = doc.record_id
         ORDER BY doc.source_id, doc.record_id DESC"
    );
    type Match = (i64, i64, String, Option<rust_decimal::Decimal>, Option<String>, Option<jiff_sqlx::Timestamp>);
    let rows = sqlx::query_as::<_, Match>(sqlx::AssertSqlSafe(sql))
        .bind(ids).bind(table).bind(can_read_inbox).bind(source.schema_id)
        .fetch_all(connection).await.map_err(crate::error::database)?;
    warnings.extend(rows.into_iter().map(|(id, record_id, number, amount, currency, received)| {
        let total = stored_total(amount, currency);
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

#[cfg(test)]
#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn received_list_uses_snapshots_and_readable_earlier_imports(pool: sqlx::PgPool) {
    use super::{service, storage, tests::database::{CHANNEL, FULL_INVOICE, build_preset}};
    use crate::auth::rbac;
    use crate::modules::xml::{service as xml, tests::database::{PROFILE, setup}};

    let (db, writer) = setup(&pool, &["xml", "einvoicing", "legal_archive"]).await;
    build_preset(&db).await;
    if rbac::init_rbac(&pool).await.is_err() {
        rbac::reload(&pool).await.unwrap();
    }
    let (schema, channel) = service::load_channel(&db, PROFILE, CHANNEL).await.unwrap();
    let (indexer, _rx) = tokio::sync::mpsc::channel(64);
    let mapping = xml::template(&db, PROFILE, INVOICE_MAPPING).await.unwrap();
    let imported = xml::import(&db, &indexer, &writer, PROFILE, &mapping, FULL_INVOICE).await.unwrap();
    let import = imported.import.unwrap().id;
    let mut connection = db.acquire().await.unwrap();
    for id in ["old", "old_unimported", "new"] {
        storage::keep_received(&mut connection, storage::NewReceived {
            schema_id: schema, channel_id: channel.id, provider_document_id: id,
            actor: writer.actor, receiver: &channel.participant_id, metadata: &serde_json::json!({}),
            xml: FULL_INVOICE,
        }).await.unwrap();
    }
    // A paged read cannot use the original for any of the three receipts.
    sqlx::query("UPDATE e_inbox SET xml = '<unreadable/>' WHERE channel_id = $1")
        .bind(channel.id).execute(&mut *connection).await.unwrap();
    sqlx::query(
        "UPDATE e_inbox SET supplier_name = NULL, invoice_total = NULL, invoice_currency = NULL,
             import_id = CASE WHEN provider_document_id = 'old' THEN $2::bigint END
         WHERE channel_id = $1 AND provider_document_id <> 'new'",
    ).bind(channel.id).bind(import).execute(&mut *connection).await.unwrap();
    sqlx::query("DELETE FROM einvoicing_received_details").execute(&mut *connection).await.unwrap();
    let ids = sqlx::query_scalar::<_, i64>("SELECT id FROM e_inbox").fetch_all(&mut *connection).await.unwrap();
    let mut page = storage::received_documents(&mut connection, &ids).await.unwrap();
    drop(connection);
    assert_eq!(page.len(), 3);
    assert!(page[2].supplier_name.is_empty());
    storage::report_links(&db, rbac::SUPERADMIN, &mut page).await.unwrap();
    for doc in [&page[0], &page[2]] {
        assert_eq!(doc.supplier_name, "Seller s.r.o.");
        assert_eq!(doc.xml_bytes, FULL_INVOICE.len() as i64);
        let total = doc.total.as_ref().unwrap();
        assert_eq!((total.amount.as_str(), total.currency.as_str()), ("135.30", "EUR"));
    }
    assert!(page[1].supplier_name.is_empty() && page[1].total.is_none());
}

#[test]
fn the_three_provider_warnings_are_marked_for_attention() {
    use common::proto::kompress::common::provider_warning::Severity;
    let warnings = provider_warnings(&serde_json::json!({"invoiceWarnings": [
        {"code":"iban_changed","message":"1"},
        {"code":"new_supplier","message":"2"},
        {"code":"sender_mismatch","message":"3"},
        {"code":"future","message":"4"}
    ]}));
    let levels: Vec<_> = warnings.iter().map(|item| {
        let Some(record_warning::Kind::ProviderWarning(warning)) = &item.kind else { panic!() };
        warning.severity()
    }).collect();
    assert_eq!(levels, [Severity::Warning, Severity::Warning, Severity::Warning, Severity::Information]);
}
