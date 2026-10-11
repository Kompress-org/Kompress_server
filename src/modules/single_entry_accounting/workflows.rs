use std::collections::{BTreeMap, BTreeSet, HashMap};

use common::proto::komp_ac::single_entry_accounting::{self as api, accounting_command::Operation, accounting_result::Result as Output, WorkflowField as Field};
use serde_json::Value;
use sqlx::{PgConnection, Postgres, Row, Transaction, TypeInfo, ValueRef};
use tonic::Status;
use uuid::Uuid;

use crate::auth::rbac::{self, action};
use crate::capabilities::contracts::{RowContext, RowMutation, RowPhase};
use crate::catalog::shared::{column_mapping::load_table_column_mappings, row_data::PhysicalRow};
use super::{books, journal, model, obligations, storage};

pub(super) async fn authorize(connection: &mut PgConnection, schema: i64, role: &str, table: &str, operation: &str) -> Result<(), Status> {
    let id: i64 = sqlx::query_scalar("SELECT id FROM table_definitions WHERE schema_id = $1 AND table_name = $2 AND NOT deleted")
        .bind(schema).bind(table).fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
    rbac::authorize_catalogue_on(connection, role, id, operation).await
}

pub(super) async fn execute(connection: &mut PgConnection, schema: i64, role: &str, actor: Uuid, profile: &str, command: api::AccountingCommand) -> Result<api::AccountingResult, Status> {
    let operation = command.operation.ok_or_else(|| Status::invalid_argument("Select an accounting operation"))?;
    for table in ["single_entry_periods", "single_entry_cash_accounts", "single_entry_obligations", "single_entry_journal", "single_entry_register_items"] {
        authorize(connection, schema, role, table, action::READ).await?;
    }
    let output = match operation {
        Operation::PostEntry(mut input) => {
            input.profile_name = profile.into();
            input.request_key = Uuid::new_v4().to_string();
            authorize(connection, schema, role, "single_entry_journal", action::INSERT).await?;
            Output::Entry(journal::post(connection, schema, role, actor, input).await?)
        }
        Operation::SaveObligation(mut input) => {
            input.profile_name = profile.into();
            let update = input.obligation.as_ref().is_some_and(|value| !value.id.is_empty());
            authorize(connection, schema, role, "single_entry_obligations", if update { action::UPDATE } else { action::INSERT }).await?;
            Output::Obligation(obligations::save(connection, schema, role, actor, input).await?)
        }
        Operation::SettleObligation(mut input) => {
            input.profile_name = profile.into();
            input.request_key = Uuid::new_v4().to_string();
            authorize(connection, schema, role, "single_entry_journal", action::INSERT).await?;
            authorize(connection, schema, role, "single_entry_obligations", action::UPDATE).await?;
            Output::Entry(obligations::settle(connection, schema, role, actor, input).await?)
        }
        Operation::PostRegisterMovement(mut input) => {
            input.profile_name = profile.into();
            input.request_key = Uuid::new_v4().to_string();
            authorize(connection, schema, role, "single_entry_register_movements", action::INSERT).await?;
            if !input.closing_allocations.is_empty() { authorize(connection, schema, role, "single_entry_journal", action::INSERT).await?; }
            Output::RegisterMovement(books::post_register_movement(connection, schema, role, actor, input).await?)
        }
        Operation::ReverseEntry(mut input) => {
            input.profile_name = profile.into();
            input.request_key = Uuid::new_v4().to_string();
            authorize(connection, schema, role, "single_entry_journal", action::INSERT).await?;
            authorize(connection, schema, role, "single_entry_obligations", action::UPDATE).await?;
            Output::Entry(journal::reverse(connection, schema, actor, input).await?)
        }
    };
    Ok(api::AccountingResult { result: Some(output) })
}

pub(super) async fn batch(connection: &mut PgConnection, schema: i64, role: &str, actor: Uuid, request: api::ExecuteBatchRequest) -> Result<api::ExecuteBatchResponse, Status> {
    let key = Uuid::parse_str(&request.request_key).map_err(|_| Status::invalid_argument("A UUID request key is required"))?;
    if request.commands.is_empty() || request.commands.len() > 100 {
        return Err(Status::invalid_argument("Submit between 1 and 100 accounting operations"));
    }
    for table in super::capability::BOOKS { authorize(connection, schema, role, table, action::READ).await?; }
    let input = serde_json::to_value(&request).map_err(crate::error::internal)?;
    let previous: Option<(Uuid, Value, Value)> = sqlx::query_as("SELECT actor_id, input, result FROM single_entry_batch_requests WHERE schema_id = $1 AND request_key = $2")
        .bind(schema).bind(key).fetch_optional(&mut *connection).await.map_err(crate::error::internal)?;
    if let Some((owner, original, result)) = previous {
        if owner != actor || original != input { return Err(Status::already_exists("This request key was used for a different batch")); }
        return serde_json::from_value(result).map_err(crate::error::internal);
    }
    let mut results = Vec::new();
    for command in request.commands {
        results.push(execute(connection, schema, role, actor, &request.profile_name, command).await?);
    }
    let response = api::ExecuteBatchResponse { results };
    sqlx::query("INSERT INTO single_entry_batch_requests (schema_id, request_key, actor_id, input, result) VALUES ($1, $2, $3, $4, $5)")
        .bind(schema).bind(key).bind(actor).bind(input).bind(serde_json::to_value(&response).map_err(crate::error::internal)?)
        .execute(connection).await.map_err(crate::error::internal)?;
    Ok(response)
}

pub(super) async fn get(connection: &mut PgConnection, schema: i64, table: i64) -> Result<api::TableWorkflow, Status> {
    let source = crate::catalog::shared::table_source::load(&mut *connection, table).await?;
    if source.schema_id != schema || source.storage.is_some() { return Err(Status::invalid_argument("Select a company table in this profile")); }
    let value: Option<Value> = sqlx::query_scalar("SELECT definition FROM single_entry_table_workflows WHERE schema_id = $1 AND table_id = $2")
        .bind(schema).bind(table).fetch_optional(connection).await.map_err(crate::error::internal)?;
    value.map(serde_json::from_value).transpose().map_err(crate::error::internal)
        .map(|value| value.unwrap_or(api::TableWorkflow { table_id: table.to_string(), ..Default::default() }))
}

fn allowed(operation: api::WorkflowOperation, field: Field) -> bool {
    use api::WorkflowOperation as Op;
    match operation {
        Op::PostEntry => matches!(field, Field::Period | Field::Date | Field::Document | Field::Description | Field::Kind | Field::CashAccount | Field::Amount | Field::AmountEur | Field::ExchangeRate | Field::RateEvidence | Field::TransferReference | Field::ClosingCase),
        Op::SettleObligation => allowed(Op::PostEntry, field) || matches!(field, Field::Obligation | Field::Revision | Field::SettledAmount),
        Op::SaveObligation => matches!(field, Field::Date | Field::Document | Field::Description | Field::Kind | Field::Amount | Field::AmountEur | Field::ExchangeRate | Field::RateEvidence | Field::Counterparty | Field::DueDate | Field::Currency | Field::Classification | Field::StatementItem | Field::OpeningPeriod),
        Op::PostRegisterMovement => matches!(field, Field::Period | Field::Date | Field::Document | Field::Description | Field::Kind | Field::AmountEur | Field::RegisterItem | Field::Quantity | Field::ClosingCase),
        Op::ReverseEntry => matches!(field, Field::Date | Field::Document | Field::Description | Field::OriginalEntry),
        Op::Unspecified => false,
    }
}

pub(super) fn validate(workflow: &api::TableWorkflow) -> Result<(), Status> {
    let operation: api::WorkflowOperation = model::choice(workflow.operation, "table accounting operation")?;
    model::id(&workflow.posting_column_id, "posting flag column")?;
    let mut fields = BTreeSet::new();
    for mapping in &workflow.fields {
        let field: Field = model::choice(mapping.field, "accounting field")?;
        if !allowed(operation, field) || !fields.insert(field) { return Err(Status::invalid_argument("An accounting field is duplicated or does not belong to this operation")); }
        validate_value(mapping.value.as_ref())?;
    }
    let required: &[Field] = match operation {
        api::WorkflowOperation::PostEntry => &[Field::Period, Field::Date, Field::Document, Field::Kind, Field::Amount, Field::AmountEur, Field::ExchangeRate],
        api::WorkflowOperation::SettleObligation => &[Field::Period, Field::Date, Field::Document, Field::Kind, Field::Amount, Field::AmountEur, Field::ExchangeRate, Field::Obligation, Field::Revision, Field::SettledAmount],
        api::WorkflowOperation::SaveObligation => &[Field::Date, Field::DueDate, Field::Document, Field::Kind, Field::Counterparty, Field::Currency, Field::Amount, Field::AmountEur, Field::ExchangeRate, Field::Classification],
        api::WorkflowOperation::PostRegisterMovement => &[Field::Period, Field::Date, Field::Document, Field::Description, Field::Kind, Field::RegisterItem, Field::Quantity, Field::AmountEur],
        api::WorkflowOperation::ReverseEntry => &[Field::Date, Field::Document, Field::Description, Field::OriginalEntry],
        api::WorkflowOperation::Unspecified => unreachable!(),
    };
    for field in required {
        if !fields.contains(field) { return Err(Status::invalid_argument(format!("Bind the accounting field {field:?}"))); }
    }
    let mut categories = BTreeSet::new();
    for allocation in &workflow.allocations {
        let category: api::TaxCategory = model::choice(allocation.category, "tax category")?;
        if !categories.insert(category) { return Err(Status::invalid_argument("A tax category is mapped twice")); }
        validate_value(allocation.value.as_ref())?;
    }
    if operation == api::WorkflowOperation::ReverseEntry && !categories.is_empty() {
        return Err(Status::invalid_argument("A reversal inherits the original classifications"));
    }
    Ok(())
}

fn validate_value(value: Option<&api::WorkflowValue>) -> Result<(), Status> {
    let value = value.ok_or_else(|| Status::invalid_argument("Select a column or enter a constant"))?;
    if !value.column_id.is_empty() {
        model::id(&value.column_id, "mapped column")?;
        if !value.constant.is_empty() { return Err(Status::invalid_argument("A field cannot use both a column and a constant")); }
    }
    Ok(())
}

pub(super) async fn save(connection: &mut PgConnection, schema: i64, actor: Uuid, mut input: api::TableWorkflow) -> Result<api::TableWorkflow, Status> {
    let table = model::id(&input.table_id, "source table")?;
    let previous = get(connection, schema, table).await?;
    if input.revision != previous.revision { return Err(Status::aborted("The accounting workflow changed; reload it before saving")); }
    validate(&input)?;
    let columns = load_table_column_mappings(&mut *connection, table, &[]).await.map_err(crate::error::internal)?;
    let posting = columns.iter().find(|column| column.id.to_string() == input.posting_column_id)
        .ok_or_else(|| Status::invalid_argument("Posting flag column is missing"))?;
    if !posting.field_type.eq_ignore_ascii_case("boolean") { return Err(Status::invalid_argument("The posting flag must be a boolean column")); }
    for value in input.fields.iter().filter_map(|mapping| mapping.value.as_ref()).chain(input.allocations.iter().filter_map(|mapping| mapping.value.as_ref())) {
        if !value.column_id.is_empty() && !columns.iter().any(|column| column.id.to_string() == value.column_id) {
            return Err(Status::invalid_argument("A mapped column does not belong to this table"));
        }
    }
    let revision = if previous.revision.is_empty() { 1 } else { model::id(&previous.revision, "workflow revision")?.checked_add(1).ok_or_else(|| Status::out_of_range("Workflow revision overflow"))? };
    let posted: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM single_entry_workflow_postings WHERE table_id = $1)")
        .bind(table).fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
    if posted && (input.operation != previous.operation || input.posting_column_id != previous.posting_column_id || input.fields != previous.fields || input.allocations != previous.allocations) {
        return Err(Status::failed_precondition("This workflow has posted evidence; create a new table or retain its mappings. It can still be disabled."));
    }
    input.revision = revision.to_string();
    let value = serde_json::to_value(&input).map_err(crate::error::internal)?;
    sqlx::query("INSERT INTO single_entry_table_workflows (schema_id, table_id, revision, definition, changed_by) VALUES ($1, $2, $3, $4, $5)
        ON CONFLICT (table_id) DO UPDATE SET revision = EXCLUDED.revision, definition = EXCLUDED.definition, changed_by = EXCLUDED.changed_by, changed_at = CURRENT_TIMESTAMP")
        .bind(schema).bind(table).bind(revision).bind(&value).bind(actor).execute(&mut *connection).await.map_err(crate::error::internal)?;
    sqlx::query("INSERT INTO single_entry_workflow_history (schema_id, table_id, revision, definition, changed_by) VALUES ($1, $2, $3, $4, $5)")
        .bind(schema).bind(table).bind(revision).bind(value).bind(actor).execute(connection).await.map_err(crate::error::internal)?;
    Ok(input)
}

fn command(workflow: &api::TableWorkflow, values: &BTreeMap<Field, String>, allocations: Vec<api::Allocation>, source: Option<api::SourceRecord>) -> Result<api::AccountingCommand, Status> {
    let text = |field| values.get(&field).cloned().unwrap_or_default();
    let number = |field| text(field).parse::<i32>().map_err(|_| Status::invalid_argument(format!("{field:?} must contain a numeric enum value")));
    let optional_number = |field| if text(field).is_empty() { Ok(0) } else { number(field) };
    let operation = model::choice::<api::WorkflowOperation>(workflow.operation, "table operation")?;
    let entry = || -> Result<api::JournalEntry, Status> { Ok(api::JournalEntry {
        period_id: text(Field::Period), booked_on: text(Field::Date), document_number: text(Field::Document), description: text(Field::Description),
        kind: number(Field::Kind)?, cash_account_id: text(Field::CashAccount), amount: text(Field::Amount), amount_eur: text(Field::AmountEur),
        exchange_rate: text(Field::ExchangeRate), exchange_rate_evidence: text(Field::RateEvidence), allocations: allocations.clone(), transfer_reference: text(Field::TransferReference),
        closing_case: optional_number(Field::ClosingCase)?, source: source.clone(), ..Default::default()
    }) };
    let operation = match operation {
        api::WorkflowOperation::PostEntry => Operation::PostEntry(api::PostEntryRequest { entry: Some(entry()?), ..Default::default() }),
        api::WorkflowOperation::SettleObligation => Operation::SettleObligation(api::SettleObligationRequest {
            obligation_id: text(Field::Obligation), expected_revision: text(Field::Revision), obligation_amount: text(Field::SettledAmount), entry: Some(entry()?), ..Default::default()
        }),
        api::WorkflowOperation::SaveObligation => Operation::SaveObligation(api::SaveObligationRequest { obligation: Some(api::Obligation {
            kind: number(Field::Kind)?, document_number: text(Field::Document), counterparty: text(Field::Counterparty), issued_on: text(Field::Date), due_on: text(Field::DueDate),
            description: text(Field::Description), currency: text(Field::Currency), amount: text(Field::Amount), amount_eur: text(Field::AmountEur), exchange_rate: text(Field::ExchangeRate),
            exchange_rate_evidence: text(Field::RateEvidence), classification: number(Field::Classification)?, statement_item: if text(Field::StatementItem).is_empty() { 0 } else { number(Field::StatementItem)? },
            opening_period_id: text(Field::OpeningPeriod), allocations, source, ..Default::default()
        }), ..Default::default() }),
        api::WorkflowOperation::PostRegisterMovement => Operation::PostRegisterMovement(api::PostRegisterMovementRequest {
            movement: Some(api::RegisterMovement { item_id: text(Field::RegisterItem), period_id: text(Field::Period), effective_on: text(Field::Date), kind: number(Field::Kind)?,
                quantity_change: text(Field::Quantity), value_change_eur: text(Field::AmountEur), document_number: text(Field::Document), reason: text(Field::Description), closing_case: optional_number(Field::ClosingCase)?, source, ..Default::default() }),
            closing_allocations: allocations, ..Default::default()
        }),
        api::WorkflowOperation::ReverseEntry => Operation::ReverseEntry(api::ReverseEntryRequest {
            entry_id: text(Field::OriginalEntry), booked_on: text(Field::Date), document_number: text(Field::Document), reason: text(Field::Description), ..Default::default()
        }),
        api::WorkflowOperation::Unspecified => unreachable!(),
    };
    Ok(api::AccountingCommand { operation: Some(operation) })
}

pub(super) async fn row(tx: &mut Transaction<'_, Postgres>, phase: RowPhase, context: &RowContext<'_, ()>) -> Result<(), Status> {
    if phase != RowPhase::AfterWrite || context.mutation == RowMutation::Delete { return Ok(()); }
    let table = context.table.table_definition_id;
    let definition: Option<Value> = sqlx::query_scalar("SELECT definition FROM single_entry_table_workflows WHERE table_id = $1")
        .bind(table).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
    let Some(definition) = definition else { return Ok(()); };
    storage::lock(&mut **tx, context.table.schema_id).await?;
    let workflow: api::TableWorkflow = serde_json::from_value(definition).map_err(crate::error::internal)?;
    let record = context.record_id.ok_or_else(|| Status::internal("Stored accounting source has no id"))?;
    let stored: Option<Value> = sqlx::query_scalar("SELECT input FROM single_entry_workflow_postings WHERE table_id = $1 AND record_id = $2")
        .bind(table).bind(record).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
    if !workflow.enabled && stored.is_none() { return Ok(()); }
    let columns = load_table_column_mappings(&mut **tx, table, &[]).await.map_err(crate::error::internal)?;
    let row = sqlx::query(sqlx::AssertSqlSafe(format!("SELECT * FROM {} WHERE id = $1", context.table.qualified_table)))
        .bind(record).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    let mut physical = HashMap::new();
    let used: BTreeSet<_> = std::iter::once(workflow.posting_column_id.as_str())
        .chain(workflow.fields.iter().filter_map(|v| v.value.as_ref()).map(|v| v.column_id.as_str()))
        .chain(workflow.allocations.iter().filter_map(|v| v.value.as_ref()).map(|v| v.column_id.as_str())).filter(|v| !v.is_empty()).collect();
    for column in columns.iter().filter(|column| used.contains(column.id.to_string().as_str())) {
        let raw = row.try_get_raw(column.physical_name.as_str()).map_err(crate::error::internal)?;
        let value = if raw.is_null() { String::new() } else {
            match raw.type_info().name() {
                "DATE" => storage::field::<jiff_sqlx::Date>(&row, &column.physical_name)?.to_jiff().to_string(),
                "NUMERIC" => storage::amount(&row, &column.physical_name)?.normalize().to_string(),
                "INT8" => storage::field::<i64>(&row, &column.physical_name)?.to_string(),
                "INT4" => storage::field::<i32>(&row, &column.physical_name)?.to_string(),
                "BOOL" => storage::field::<bool>(&row, &column.physical_name)?.to_string(),
                "TEXT" | "VARCHAR" => storage::field::<String>(&row, &column.physical_name)?,
                _ => return Err(Status::invalid_argument(format!("Unsupported accounting source type in {}", column.display_name))),
            }
        };
        physical.insert(column.physical_name.clone(), value);
    }
    let physical = PhysicalRow::from_storage(physical);
    let value = |id: &str| -> Result<String, Status> {
        let column = columns.iter().find(|column| column.id.to_string() == id).ok_or_else(|| Status::failed_precondition("An accounting mapping points to a missing column"))?;
        Ok(physical.get(&column.physical_name).cloned().unwrap_or_default())
    };
    let posting = value(&workflow.posting_column_id)?;
    if posting != "true" {
        if stored.is_some() { return Err(Status::failed_precondition("This row was posted; use a reversal or correcting document")); }
        return Ok(());
    }
    let resolve = |mapping: &api::WorkflowValue| if mapping.column_id.is_empty() { Ok(mapping.constant.clone()) } else { value(&mapping.column_id) };
    let mut values = BTreeMap::new();
    for mapping in &workflow.fields {
        values.insert(model::choice(mapping.field, "accounting field")?, resolve(mapping.value.as_ref().ok_or_else(|| Status::data_loss("Missing workflow mapping"))?)?);
    }
    let mut allocations = Vec::new();
    for mapping in &workflow.allocations {
        let amount = resolve(mapping.value.as_ref().ok_or_else(|| Status::data_loss("Missing allocation mapping"))?)?;
        if !amount.is_empty() && !model::eur(&amount)?.is_zero() { allocations.push(api::Allocation { category: mapping.category, amount_eur: amount }); }
    }
    let evidence = serde_json::to_value(command(&workflow, &values, allocations.clone(), None)?).map_err(crate::error::internal)?;
    if let Some(stored) = stored {
        if stored != evidence { return Err(Status::failed_precondition("Posted accounting values cannot be overwritten; record a reversal or a correcting document")); }
        return Ok(());
    }
    let actor = context.actor_id.ok_or_else(|| Status::permission_denied("Accounting posting requires an authenticated user"))?;
    let role: String = sqlx::query_scalar("SELECT role FROM users WHERE id = $1").bind(actor).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    let source = api::SourceRecord { table_id: table.to_string(), record_id: record.to_string(), revision: context.revision.to_string() };
    let result = execute(&mut **tx, context.table.schema_id, &role, actor, context.table.profile_name, command(&workflow, &values, allocations, Some(source))?).await?;
    enqueue(tx, context.table.profile_name, &result).await?;
    sqlx::query("INSERT INTO single_entry_workflow_postings (schema_id, table_id, record_id, source_revision, workflow_revision, input, result, created_by) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)")
        .bind(context.table.schema_id).bind(table).bind(record).bind(context.revision).bind(model::id(&workflow.revision, "workflow revision")?)
        .bind(evidence).bind(serde_json::to_value(result).map_err(crate::error::internal)?).bind(actor).execute(&mut **tx).await.map_err(crate::error::internal)?;
    Ok(())
}

pub(super) async fn enqueue(tx: &mut Transaction<'_, Postgres>, profile: &str, result: &api::AccountingResult) -> Result<(), Status> {
    let (table, id) = match result.result.as_ref().ok_or_else(|| Status::internal("Accounting result missing"))? {
        Output::Entry(value) => ("single_entry_journal", &value.id),
        Output::Obligation(value) => ("single_entry_obligations", &value.id),
        Output::RegisterMovement(value) => ("single_entry_register_movements", &value.id),
    };
    crate::search::enqueue_search_index_job(tx, profile, table, model::id(id, "posted record")?, crate::search::SearchIndexOperation::Upsert).await.map_err(crate::error::internal)
}
