//! An issued invoice can only be changed by issuing another document.
use super::{api, storage, xml};
use crate::auth::rbac::{self, action};
use crate::catalog::shared::{
    cell::Cell, column_mapping::load_table_column_mappings, link_paths::LinkDisplayCache,
    row_data::{ColumnNames, PhysicalRow},
};
use crate::db::DatabaseContext;
use crate::modules::einvoicing::{presets::DocumentType, received::{CAC, CBC}, ubl::Node};
use crate::modules::xml::service::{Element, Value};
use crate::search::{IndexCommand, IndexCommandData, notify_indexer};
use crate::tables_data::{
    grpc::UserTablePreferences,
    operations::{
        post_table_data::{IncomingRow, TransactionalInsert, insert_row_in_transaction},
        record_duplicate,
    },
    row_locks::FreezeState, write_transaction,
};
use common::proto::kompress::{common::CellWrite, tables_data::RecordDuplicateRequest};
use tokio::sync::mpsc;
use tonic::Status;
use uuid::Uuid;

fn child<'a>(element: &'a Element, namespace: &str, name: &str) -> Result<&'a Element, Status> {
    element.children.iter().find(|field| field.matches(Some(namespace), name)).ok_or_else(unavailable)
}

fn column<'a>(parent: &'a Element, name: &str) -> Result<&'a str, Status> {
    match child(parent, CBC, name)?.text.export.as_ref() {
        Some(Value::Column { physical, .. }) => Ok(physical),
        _ => Err(unavailable()),
    }
}

// Purpose is local to the reference, so it has no XML path. Resolve its
// two-choice domain, never an editable label or the current formula result.
async fn purpose_column(connection: &mut sqlx::PgConnection, table: i64) -> Result<Option<String>, Status> {
    let rules = crate::table_validation::runtime::load_runtime_validations(connection, table).await?;
    let mut candidates = rules.into_iter().filter_map(|(column, rule)| {
        let options = rule.allowed_values?.values;
        (options.len() == 2 && ["advance", "change"].iter().all(|value| options.iter().any(|item| item == value)))
            .then_some(column)
    });
    let purpose = candidates.next();
    Ok(purpose.filter(|_| candidates.next().is_none()))
}

pub(in crate::modules::einvoicing) struct Binding {
    scope: usize,
    owner: String,
    original_link: String,
    purpose: String,
}

pub(in crate::modules::einvoicing) async fn binding(
    connection: &mut sqlx::PgConnection,
    template: &xml::service::Template,
) -> Result<Option<Binding>, Status> {
    let root = &template.root;
    if storage::type_column(template).is_err() || column(root, "ID").is_err() || column(root, "IssueDate").is_err() {
        return Ok(None);
    }
    let mut binding = None;
    for field in root.children.iter().filter(|field| field.matches(Some(CAC), "BillingReference")) {
        let Some(repeat) = field.repeat.filter(|repeat| repeat.exports) else { continue };
        let references = &template.scopes[repeat.scope];
        if references.parent != Some(0) || references.via.is_some() {
            continue;
        }
        let Some(owner) = &references.link else { continue };
        let Ok(reference) = child(field, CAC, "InvoiceDocumentReference") else { continue };
        let Ok(number) = column(reference, "ID") else { continue };
        let original_link = sqlx::query_scalar::<_, String>(
            "SELECT link.physical_name FROM table_definition_columns output
             JOIN table_definition_link_projections p ON p.output_column_id = output.id
             JOIN table_definition_columns link ON link.id = p.link_column_id
             JOIN table_definition_links target ON target.column_id = link.id
             WHERE output.table_definition_id = $1 AND output.physical_name = $2
               AND target.linked_table_id = $3 AND link.physical_name <> $4",
        ).bind(references.table_id).bind(number).bind(template.scopes[0].table_id).bind(owner)
            .fetch_optional(&mut *connection).await.map_err(crate::error::database)?;
        let Some(original_link) = original_link else { continue };
        let Some(purpose) = purpose_column(connection, references.table_id).await? else { continue };
        if binding.is_some() {
            return Ok(None);
        }
        binding = Some(Binding { scope: repeat.scope, owner: owner.clone(), original_link, purpose });
    }
    Ok(binding)
}

fn unavailable() -> Status {
    crate::i18n::status(
        tonic::Code::FailedPrecondition,
        "server-invoice-issued-required",
    )
}

fn domestic_party(root: Node<'_>, party: &'static str) -> bool {
    let Ok(party) = root.one(CAC, party).and_then(|node| node.one(CAC, "Party")) else {
        return false;
    };
    if let Some(id) = party.children(CAC, "PartyTaxScheme").find_map(|scheme| {
        let tax = scheme.one(CAC, "TaxScheme").ok()?.value("ID").ok()?;
        (tax == "VAT").then(|| scheme.value("CompanyID").ok()).flatten()
    }) {
        return id.starts_with("SK");
    }
    party.one(CAC, "PostalAddress")
        .and_then(|address| address.one(CAC, "Country"))
        .and_then(|country| country.value("IdentificationCode"))
        .ok() == Some("SK")
}

pub(in crate::modules::einvoicing) fn choices(
    document: &xml::XmlElement,
) -> Vec<(api::DraftKind, &'static str)> {
    use DocumentType as D;
    use api::DraftKind::{Correction, CreditNote};
    let Some(kind) = DocumentType::of(document) else {
        return Vec::new();
    };
    let credit = match kind {
        D::SelfBilledInvoice | D::SelfBilledDebitNote => return vec![(CreditNote, "261")],
        D::FactoredInvoice => "396",
        D::CommercialInvoice | D::TaxInvoice | D::DebitNote => "381",
        _ => return Vec::new(),
    };
    let mut available = vec![(CreditNote, credit)];
    if domestic_party(Node(document), "AccountingSupplierParty")
        && domestic_party(Node(document), "AccountingCustomerParty")
    {
        available.push((Correction, "384"));
    }
    available
}

pub(in crate::modules::einvoicing) async fn create(
    db: &DatabaseContext,
    request: &api::CreateInvoiceDraftRequest,
    actor: Uuid,
    role: &str,
    preferences: &UserTablePreferences,
    indexer: &mpsc::Sender<IndexCommand>,
) -> Result<api::InvoiceDraft, Status> {
    let kind = api::DraftKind::try_from(request.kind).map_err(|_| unavailable())?;
    let operation = request
        .operation_id
        .parse::<Uuid>()
        .map_err(|_| Status::invalid_argument("Invalid operation id."))?;
    let _plans = crate::catalog::shared::read_plan_cache::read_before_save(db).await;
    write_transaction::retry(|| async {
        let mut tx = write_transaction::begin(db).await?;
        let profile = &request.profile_name;
        let schema = super::require_enabled(&mut tx, profile).await?;
        let (table, record, xml, mapping) = if request.record_id > 0 {
            super::super::printed::source(&mut tx, schema, request.record_id).await?.ok_or_else(unavailable)?
        } else {
            let (table, record, xml, digest, mapping) = sqlx::query_as::<_, (i64, i64, String, String, String)>(
                "SELECT d.source_table_id, d.record_id, d.xml, d.document_sha256, d.route->>'mapping'
                 FROM einvoicing_deliveries d
                 JOIN einvoicing_channels c ON c.id = d.channel_id
                 JOIN xml_mappings m ON m.id = c.mapping_id AND m.table_id = d.source_table_id
                 WHERE d.schema_id = $1 AND d.id = $2 AND d.status = 'accepted' AND NOT d.sandbox AND NOT d.retried
                 FOR SHARE OF c, m",
            ).bind(schema).bind(request.delivery_id).fetch_optional(&mut *tx).await
                .map_err(crate::error::database)?.ok_or_else(unavailable)?;
            storage::verify_xml(&xml, &digest)?;
            (table, record, xml, mapping)
        };
        rbac::authorize_catalogue_on(&mut tx, role, table, action::READ).await?;
        let (source, state) = storage::lock_source(&mut tx, table, record).await?;
        if state != FreezeState::Sealed || source.schema_id != schema {
            return Err(unavailable());
        }
        let code = choices(&xml::parse(&xml)?).into_iter().find(|(action, _)| *action == kind)
            .map(|(_, code)| code).ok_or_else(unavailable)?;
        let expected_revision = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT row_revision FROM {} WHERE id = $1", source.physical_relation(),
        ))).bind(record).fetch_one(&mut *tx).await.map_err(crate::error::database)?;
        let (_, template) = xml::service::mapping_on(&mut tx, schema, &mapping).await?;
        if template.scopes[0].table_id != table {
            return Err(unavailable());
        }
        let Binding { scope, owner, original_link, purpose } =
            binding(&mut tx, &template).await?.ok_or_else(unavailable)?;
        let references = &template.scopes[scope];
        rbac::authorize_catalogue_on(&mut tx, role, references.table_id, action::INSERT).await?;
        let root = &template.root;
        let names = ColumnNames::from_mappings(&load_table_column_mappings(&mut *tx, table, &[])
            .await.map_err(crate::error::database)?)?;
        let defaults = crate::tables_data::operations::value_overrides::targets(&mut *tx, table).await?;
        let mut data = std::collections::HashMap::new();
        let mut set = |physical: &str, value: Cell| -> Result<(), Status> {
            let write = if defaults.contains_key(physical) {
                CellWrite::manual(value.to_proto())
            } else {
                CellWrite::from(value.to_proto())
            };
            data.insert(names.alias(physical)?.to_owned(), write);
            Ok(())
        };
        set(storage::type_column(&template)?, Cell::Text(code.into()))?;
        set(column(root, "ID")?, Cell::Empty)?;
        set(column(root, "IssueDate")?, Cell::Empty)?;
        let mut omitted = Vec::new();
        if kind == api::DraftKind::CreditNote {
            for (parent, name) in [
                (None, "DueDate"), (None, "TaxPointDate"), (Some("Delivery"), "ActualDeliveryDate"),
                (Some("InvoicePeriod"), "StartDate"), (Some("InvoicePeriod"), "EndDate"),
            ] {
                let Some(group) = parent.map_or(Some(root), |group| child(root, CAC, group).ok()) else { continue };
                if let Ok(field) = column(group, name) {
                    set(field, Cell::Empty)?;
                }
            }
            for field in &root.children {
                if ["BillingReference", "AdditionalDocumentReference", "PaymentMeans"].iter()
                    .any(|name| field.matches(Some(CAC), name))
                    && let Some(repeat) = field.repeat.filter(|repeat| repeat.exports)
                {
                    let scope = &template.scopes[repeat.scope];
                    if scope.parent == Some(0) && scope.via.is_none() {
                        omitted.push(scope.table_id);
                    }
                }
            }
        }
        let request = RecordDuplicateRequest {
            profile_name: profile.clone(),
            table_name: source.relation,
            id: record,
            expected_revision,
            data,
            ..Default::default()
        };
        let mut copy = record_duplicate::copy_in_transaction(
            db, &mut tx, &request, &omitted, actor, role, preferences, indexer, operation,
        ).await?;
        if !copy.replayed {
            let link = |id| Cell::Link { id, revision: None };
            let insert = TransactionalInsert {
                profile_name: profile.clone(),
                table_name: references.table_name.clone(),
                row: IncomingRow::MappedInputs(PhysicalRow::from_storage(std::collections::HashMap::from([
                    (owner.clone(), link(copy.id)),
                    (original_link, link(record)),
                    (purpose, Cell::Text("change".into())),
                ]))),
                actor,
                user_timezone: preferences.timezone.clone(),
                phone_country: Some(preferences.phone_country.clone()),
            };
            let reference = insert_row_in_transaction(db, &mut tx, insert, indexer, &mut LinkDisplayCache::default()).await?;
            copy.written.push(IndexCommand::AddOrUpdate(IndexCommandData {
                profile_name: profile.clone(), table_name: references.table_name.clone(), row_id: reference.inserted_id,
            }));
        }
        write_transaction::commit(tx, Some(actor)).await?;
        for command in copy.written {
            notify_indexer(indexer, command);
        }
        Ok(api::InvoiceDraft { record_id: copy.id })
    }).await
}
