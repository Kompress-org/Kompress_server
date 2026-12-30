use common::field_type::FieldType;
use std::collections::{BTreeMap, BTreeSet, HashMap};

use common::proto::kompress::single_entry_accounting::{
    self as api, WorkflowField as Field, accounting_command::Operation,
    accounting_result::Result as Output,
};
use rust_decimal::Decimal;
use serde_json::Value;
use sqlx::{PgConnection, Postgres, Row, Transaction, TypeInfo, ValueRef};
use tonic::Status;
use uuid::Uuid;

use super::{journal, model, obligations, storage};
use crate::auth::rbac::{self, action};
use crate::capabilities::contracts::{RowContext, RowMutation, RowPhase};
use crate::catalog::shared::{column_mapping::load_table_column_mappings, row_data::PhysicalRow};
use crate::column_types::column_text::column_text;
use crate::column_types::money::{format_decimal, money_from_decimal, money_to_proto};
use crate::column_types::temporal::InstantText;

pub(super) async fn authorize(
    connection: &mut PgConnection,
    schema: i64,
    role: &str,
    table: &str,
    operation: &str,
) -> Result<(), Status> {
    let id: i64 = crate::catalog::repo::tables::id_in_schema(&mut *connection, schema, table)
        .await
        .and_then(crate::catalog::repo::required)
        .map_err(crate::error::internal)?;
    rbac::authorize_catalogue_on(connection, role, id, operation).await
}

pub(super) async fn execute(
    connection: &mut PgConnection,
    schema: i64,
    role: &str,
    actor: Uuid,
    profile: &str,
    command: api::AccountingCommand,
) -> Result<api::AccountingResult, Status> {
    execute_correcting(connection, schema, role, actor, profile, command, None).await
}

async fn execute_correcting(
    connection: &mut PgConnection,
    schema: i64,
    role: &str,
    actor: Uuid,
    profile: &str,
    command: api::AccountingCommand,
    corrects: Option<i64>,
) -> Result<api::AccountingResult, Status> {
    let operation = command
        .operation
        .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-79ef37b85062"))?;
    for table in [
        "se_periods",
        "se_cash_accounts",
        "se_categories",
        "se_book_classes",
        "se_obligations",
        "se_postings",
        "se_stock",
    ] {
        authorize(connection, schema, role, table, action::READ).await?;
    }
    let output = match operation {
        Operation::Post(mut input) => {
            input.profile_name = profile.into();
            input.request_key = Uuid::new_v4().to_string();
            authorize(
                connection,
                schema,
                role,
                "se_postings",
                action::INSERT,
            )
            .await?;
            Output::Posting(journal::post_correcting(connection, schema, role, actor, input, corrects).await?)
        }
        Operation::SaveObligation(mut input) => {
            input.profile_name = profile.into();
            let update = input
                .obligation
                .as_ref()
                .is_some_and(|value| !value.id.is_empty());
            authorize(
                connection,
                schema,
                role,
                "se_obligations",
                if update {
                    action::UPDATE
                } else {
                    action::INSERT
                },
            )
            .await?;
            if input.posting.is_some() {
                authorize(
                    connection,
                    schema,
                    role,
                    "se_postings",
                    action::INSERT,
                )
                .await?;
            }
            Output::Obligation(obligations::save(connection, schema, role, actor, input).await?)
        }
        Operation::Reverse(mut input) => {
            input.profile_name = profile.into();
            input.request_key = Uuid::new_v4().to_string();
            authorize(
                connection,
                schema,
                role,
                "se_postings",
                action::INSERT,
            )
            .await?;
            Output::Posting(journal::reverse(connection, schema, actor, input).await?)
        }
    };
    Ok(api::AccountingResult {
        result: Some(output),
    })
}

pub(super) async fn batch(
    connection: &mut PgConnection,
    schema: i64,
    role: &str,
    actor: Uuid,
    request: api::ExecuteBatchRequest,
) -> Result<api::ExecuteBatchResponse, Status> {
    let key = Uuid::parse_str(&request.request_key)
        .map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-037c545adddf"))?;
    if request.commands.is_empty() || request.commands.len() > 100 {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-0da15a6cd9aa",
        ));
    }
    for table in super::capability::BOOKS {
        authorize(connection, schema, role, table, action::READ).await?;
    }
    let input = serde_json::to_value(&request).map_err(crate::error::internal)?;
    let previous = sqlx::query!("SELECT actor_id, input, result FROM single_entry_batch_requests WHERE schema_id = $1 AND request_key = $2", schema, key).fetch_optional(&mut *connection).await.map_err(crate::error::internal)?;
    if let Some(previous) = previous {
        if previous.actor_id != actor || previous.input != input {
            return Err(crate::i18n::status(
                tonic::Code::AlreadyExists,
                "server-b5fab00e27f4",
            ));
        }
        return serde_json::from_value(previous.result).map_err(crate::error::internal);
    }
    let mut results = Vec::new();
    for command in request.commands {
        results.push(
            execute(
                connection,
                schema,
                role,
                actor,
                &request.profile_name,
                command,
            )
            .await?,
        );
    }
    let response = api::ExecuteBatchResponse { results };
    sqlx::query!(
        "INSERT INTO single_entry_batch_requests (schema_id, request_key, actor_id, input, result) VALUES ($1, $2, $3, $4, $5)",
        schema, key, actor, input, serde_json::to_value(&response).map_err(crate::error::internal)?,
    )
        .execute(connection).await.map_err(crate::error::internal)?;
    Ok(response)
}

pub(super) async fn get(
    connection: &mut PgConnection,
    schema: i64,
    table: i64,
) -> Result<api::TableWorkflow, Status> {
    let source = crate::catalog::shared::table_source::load(&mut *connection, table).await?;
    if source.schema_id != schema || source.storage.is_some() {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-8207ad331d46",
        ));
    }
    let value: Option<Value> = sqlx::query_scalar!("SELECT definition FROM single_entry_table_workflows WHERE schema_id = $1 AND table_id = $2", schema, table).fetch_optional(connection).await.map_err(crate::error::internal)?;
    value
        .map(serde_json::from_value)
        .transpose()
        .map_err(crate::error::internal)
        .map(|value| {
            value.unwrap_or(api::TableWorkflow {
                table_id: table.to_string(),
                ..Default::default()
            })
        })
}

fn allowed(operation: api::WorkflowOperation, field: Field) -> bool {
    use api::WorkflowOperation as Op;
    match operation {
        Op::Post => matches!(
            field,
            Field::Period
                | Field::Date
                | Field::Document
                | Field::Description
                | Field::Kind
                | Field::RateEvidence
        ),
        Op::SaveObligation => matches!(
            field,
            Field::Period
                | Field::Date
                | Field::Document
                | Field::Description
                | Field::Kind
                | Field::RateEvidence
                | Field::ObligationKind
                | Field::Counterparty
                | Field::DueDate
                | Field::Currency
                | Field::Classification
                | Field::StatementLine
                | Field::IssueDate
        ),
        Op::Reverse => matches!(
            field,
            Field::Date | Field::Document | Field::Description | Field::OriginalPosting
        ),
        Op::Unspecified => false,
    }
}

pub(super) fn validate(workflow: &api::TableWorkflow) -> Result<(), Status> {
    let operation: api::WorkflowOperation =
        model::choice(workflow.operation, "table accounting operation")?;
    model::id(&workflow.posting_column_id, "posting flag column")?;
    let mut fields = BTreeSet::new();
    for mapping in &workflow.fields {
        let field: Field = model::choice(mapping.field, "accounting field")?;
        if !allowed(operation, field) || !fields.insert(field) {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-ab5ce2d6c44b",
            ));
        }
        validate_value(mapping.value.as_ref())?;
    }
    // Every posting needs a description, so a workflow that posts binds one.
    let posting: &[Field] = &[
        Field::Period,
        Field::Date,
        Field::Document,
        Field::Description,
        Field::Kind,
    ];
    let required: &[Field] = match operation {
        api::WorkflowOperation::Post => posting,
        api::WorkflowOperation::SaveObligation => &[
            Field::Date,
            Field::DueDate,
            Field::Document,
            Field::ObligationKind,
            Field::Counterparty,
            Field::Currency,
            Field::Classification,
        ],
        api::WorkflowOperation::Reverse => &[
            Field::Date,
            Field::Document,
            Field::Description,
            Field::OriginalPosting,
        ],
        api::WorkflowOperation::Unspecified => unreachable!(),
    };
    for field in required.iter().chain(
        if operation == api::WorkflowOperation::SaveObligation && !workflow.lines.is_empty() {
            posting
        } else {
            &[]
        },
    ) {
        if !fields.contains(field) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-4bfe62728c16",
                &[("v0", format!("{:?}", field))],
            ));
        }
    }
    match operation {
        api::WorkflowOperation::Post if workflow.lines.is_empty() => {
            return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-773cb24251d5"));
        }
        api::WorkflowOperation::Reverse if !workflow.lines.is_empty() => {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-78bd6aad15c0",
            ));
        }
        _ => {}
    }
    for line in &workflow.lines {
        use api::LineTarget as Target;
        let target: Target = model::choice(line.target, "line target")?;
        // The category row itself is checked when the posting is recorded.
        let category = model::optional_id(&line.category_id, "category")?.is_some();
        match target {
            Target::Category if !category || line.item.is_some() => {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-1431ccf2c946",
                ));
            }
            Target::Category => {}
            // The obligation saved by this workflow is the default item of its lines.
            Target::Obligation
                if operation == api::WorkflowOperation::SaveObligation
                    && line.item.is_none()
                    && !category => {}
            _ if category => {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-ffafa47e3ecd",
                ));
            }
            _ => validate_value(line.item.as_ref())?,
        }
        if line.amount_accounting.is_none() && line.quantity.is_none() {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-e81a1c838a12",
            ));
        }
        for value in [&line.amount_accounting, &line.amount, &line.quantity]
            .into_iter()
            .flatten()
        {
            validate_value(Some(value))?;
        }
    }
    Ok(())
}

fn validate_value(value: Option<&api::WorkflowValue>) -> Result<(), Status> {
    let value =
        value.ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-4c1344db8b52"))?;
    if !value.column_id.is_empty() {
        model::id(&value.column_id, "mapped column")?;
        if !value.constant.is_empty() {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-ec6d492f3a27",
            ));
        }
    }
    Ok(())
}

pub(super) async fn save(
    connection: &mut PgConnection,
    schema: i64,
    actor: Uuid,
    mut input: api::TableWorkflow,
) -> Result<api::TableWorkflow, Status> {
    let table = model::id(&input.table_id, "source table")?;
    let previous = get(connection, schema, table).await?;
    if input.revision != previous.revision {
        return Err(crate::i18n::status(
            tonic::Code::Aborted,
            "server-1da8ccba51a1",
        ));
    }
    validate(&input)?;
    let columns = load_table_column_mappings(&mut *connection, table, &[])
        .await
        .map_err(crate::error::internal)?;
    let posting = columns
        .iter()
        .find(|column| column.id.to_string() == input.posting_column_id)
        .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-61c93761bd2b"))?;
    if posting.field_type != FieldType::Boolean {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-0676200e486b",
        ));
    }
    for value in input
        .fields
        .iter()
        .filter_map(|mapping| mapping.value.as_ref())
        .chain(input.lines.iter().flat_map(line_values))
    {
        if !value.column_id.is_empty()
            && !columns
                .iter()
                .any(|column| column.id.to_string() == value.column_id)
        {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-5db2cf6746ce",
            ));
        }
    }
    let revision = if previous.revision.is_empty() {
        1
    } else {
        model::id(&previous.revision, "workflow revision")?
            .checked_add(1)
            .ok_or_else(|| crate::i18n::status(tonic::Code::OutOfRange, "server-6a09c9d67eaa"))?
    };
    let posted: bool = sqlx::query_scalar!(
        r#"SELECT EXISTS (SELECT 1 FROM single_entry_workflow_postings WHERE table_id = $1) AS "exists!""#,
        table,
    )
    .fetch_one(&mut *connection)
    .await
    .map_err(crate::error::internal)?;
    if posted
        && (input.operation != previous.operation
            || input.posting_column_id != previous.posting_column_id
            || input.fields != previous.fields
            || input.lines != previous.lines)
    {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-d969105c872f",
        ));
    }
    input.revision = revision.to_string();
    let value = serde_json::to_value(&input).map_err(crate::error::internal)?;
    sqlx::query!(
        "INSERT INTO single_entry_table_workflows (schema_id, table_id, revision, definition, changed_by) VALUES ($1, $2, $3, $4, $5)
        ON CONFLICT (table_id) DO UPDATE SET revision = EXCLUDED.revision, definition = EXCLUDED.definition, changed_by = EXCLUDED.changed_by, changed_at = CURRENT_TIMESTAMP",
        schema, table, revision, &value, actor,
    ).execute(&mut *connection).await.map_err(crate::error::internal)?;
    sqlx::query!("INSERT INTO single_entry_workflow_history (schema_id, table_id, revision, definition, changed_by) VALUES ($1, $2, $3, $4, $5)", schema, table, revision, value, actor).execute(connection).await.map_err(crate::error::internal)?;
    Ok(input)
}

fn line_values(line: &api::WorkflowLine) -> impl Iterator<Item = &api::WorkflowValue> {
    [
        &line.item,
        &line.amount_accounting,
        &line.amount,
        &line.quantity,
    ]
    .into_iter()
    .flatten()
}

/// Resolves the bound lines of a row. A line whose values are all blank or
/// zero is left out; otherwise an explicit zero is kept, such as the foreign
/// amount of a change in accounting value only. Accounting amounts are money
/// in the profile's `accounting` currency. The foreign amount comes back
/// beside its line, because its currency is the item's: `priced` turns it
/// into money.
fn lines(
    workflow: &api::TableWorkflow,
    accounting: &str,
    resolve: impl Fn(&api::WorkflowValue) -> Result<String, Status>,
) -> Result<Vec<(api::PostingLine, Option<Decimal>)>, Status> {
    let value =
        |mapping: &Option<api::WorkflowValue>, negate: bool| -> Result<Option<Decimal>, Status> {
            let Some(mapping) = mapping else {
                return Ok(None);
            };
            let value = resolve(mapping)?;
            if value.is_empty() {
                return Ok(None);
            }
            let number = model::decimal(&value, "posting line value")?;
            // Negating zero would spell it `-0`.
            Ok(Some(if negate && !number.is_zero() { -number } else { number }))
        };
    let text = |value: Option<Decimal>| {
        value
            .map(|number| format_decimal(&number))
            .unwrap_or_default()
    };
    let accounting_money = |value: Option<Decimal>| {
        money_from_decimal(value.unwrap_or_default(), accounting)
            .map(|money| money_to_proto(&money))
            .map_err(Status::invalid_argument)
    };
    let mut result = Vec::new();
    for line in &workflow.lines {
        let amount_accounting = value(&line.amount_accounting, line.negate)?;
        let amount = value(&line.amount, line.negate)?;
        let quantity = value(&line.quantity, line.negate)?;
        if [amount_accounting, amount, quantity]
            .iter()
            .all(|value| value.is_none_or(|number| number.is_zero()))
        {
            continue;
        }
        let (amount_accounting, quantity) = (accounting_money(amount_accounting)?, text(quantity));
        let item = line
            .item
            .as_ref()
            .map(&resolve)
            .transpose()?
            .unwrap_or_default();
        let transit = line.target == api::LineTarget::Transit as i32;
        let posting = api::PostingLine {
            target: line.target,
            item_id: if transit { String::new() } else { item.clone() },
            transfer_reference: if transit { item } else { String::new() },
            category_id: line.category_id.clone(),
            amount_accounting: Some(amount_accounting),
            amount: None,
            quantity,
        };
        result.push((posting, amount));
    }
    Ok(result)
}

/// Gives each line's foreign amount the currency of the line's item, the same
/// currency the journal requires. A line without an obligation means the one
/// a `SaveObligation` workflow records, in its mapped currency.
async fn priced(
    connection: &mut PgConnection,
    schema: i64,
    accounting: &str,
    workflow: &api::TableWorkflow,
    values: &BTreeMap<Field, String>,
    lines: Vec<(api::PostingLine, Option<Decimal>)>,
) -> Result<Vec<api::PostingLine>, Status> {
    let new_obligation = (workflow.operation == api::WorkflowOperation::SaveObligation as i32)
        .then(|| values.get(&Field::Currency).map(String::as_str))
        .flatten();
    let mut result = Vec::with_capacity(lines.len());
    for (mut line, amount) in lines {
        if let Some(amount) = amount {
            let currency =
                journal::line_currency(connection, schema, accounting, &line, new_obligation)
                    .await?;
            let amount = money_from_decimal(amount, &currency).map_err(Status::invalid_argument)?;
            line.amount = Some(money_to_proto(&amount));
        }
        result.push(line);
    }
    Ok(result)
}

fn command(
    workflow: &api::TableWorkflow,
    values: &BTreeMap<Field, String>,
    lines: Vec<api::PostingLine>,
    source: Option<api::SourceRecord>,
) -> Result<api::AccountingCommand, Status> {
    let text = |field| values.get(&field).cloned().unwrap_or_default();
    let number = |field| {
        text(field).parse::<i32>().map_err(|_| {
            crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-cd04c9f40876",
                &[("v0", format!("{:?}", field))],
            )
        })
    };
    let operation = model::choice::<api::WorkflowOperation>(workflow.operation, "table operation")?;
    let posting = || -> Result<api::Posting, Status> {
        Ok(api::Posting {
            period_id: text(Field::Period),
            booked_on: text(Field::Date),
            document_number: text(Field::Document),
            description: text(Field::Description),
            kind: number(Field::Kind)?,
            exchange_rate_evidence: text(Field::RateEvidence),
            lines: lines.clone(),
            source: source.clone(),
            ..Default::default()
        })
    };
    let operation = match operation {
        api::WorkflowOperation::Post => Operation::Post(api::PostRequest {
            posting: Some(posting()?),
            ..Default::default()
        }),
        api::WorkflowOperation::SaveObligation => {
            Operation::SaveObligation(api::SaveObligationRequest {
                obligation: Some(api::Obligation {
                    kind: number(Field::ObligationKind)?,
                    document_number: text(Field::Document),
                    counterparty: text(Field::Counterparty),
                    issued_on: Some(text(Field::IssueDate))
                        .filter(|value| !value.is_empty())
                        .unwrap_or_else(|| text(Field::Date)),
                    due_on: text(Field::DueDate),
                    description: text(Field::Description),
                    currency: text(Field::Currency),
                    class_id: text(Field::Classification),
                    line_id: text(Field::StatementLine),
                    source: source.clone(),
                    ..Default::default()
                }),
                posting: if lines.is_empty() {
                    None
                } else {
                    Some(posting()?)
                },
                ..Default::default()
            })
        }
        api::WorkflowOperation::Reverse => Operation::Reverse(api::ReverseRequest {
            posting_id: text(Field::OriginalPosting),
            booked_on: text(Field::Date),
            document_number: text(Field::Document),
            reason: text(Field::Description),
            ..Default::default()
        }),
        api::WorkflowOperation::Unspecified => unreachable!(),
    };
    Ok(api::AccountingCommand {
        operation: Some(operation),
    })
}

pub(super) async fn row(
    tx: &mut Transaction<'_, Postgres>,
    phase: RowPhase,
    context: &RowContext<'_, ()>,
) -> Result<(), Status> {
    if phase != RowPhase::AfterWrite || context.mutation == RowMutation::Delete {
        return Ok(());
    }
    let table = context.table.table_definition_id;
    let definition: Option<Value> = sqlx::query_scalar!(
        "SELECT definition FROM single_entry_table_workflows WHERE table_id = $1",
        table,
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    let Some(definition) = definition else {
        return Ok(());
    };
    storage::lock(&mut **tx, context.table.schema_id).await?;
    let workflow: api::TableWorkflow =
        serde_json::from_value(definition).map_err(crate::error::internal)?;
    let record = context
        .record_id
        .ok_or_else(|| crate::i18n::status(tonic::Code::Internal, "server-14cc47ed14ef"))?;
    let stored = sqlx::query!(
        "SELECT input, result FROM single_entry_workflow_postings WHERE table_id = $1 AND record_id = $2 ORDER BY id DESC LIMIT 1",
        table,
        record,
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    if !workflow.enabled && stored.is_none() {
        return Ok(());
    }
    let columns = load_table_column_mappings(&mut **tx, table, &[])
        .await
        .map_err(crate::error::internal)?;
    let sources = crate::column_types::row_currency::CurrencySources::load(&mut **tx, table, &columns).await?;
    let currencies = crate::column_types::row_currency::currency_select_items(&columns, "current_row.", &sources)?.into_iter().map(|item| format!(", {item}")).collect::<String>();
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT current_row.*{currencies} FROM {} current_row WHERE id = $1",
        context.table.qualified_table
    )))
    .bind(record)
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    let mut physical = HashMap::new();
    let used: BTreeSet<_> = std::iter::once(workflow.posting_column_id.as_str())
        .chain(
            workflow
                .fields
                .iter()
                .filter_map(|v| v.value.as_ref())
                .map(|v| v.column_id.as_str()),
        )
        .chain(
            workflow
                .lines
                .iter()
                .flat_map(line_values)
                .map(|v| v.column_id.as_str()),
        )
        .filter(|v| !v.is_empty())
        .collect();
    for column in columns
        .iter()
        .filter(|column| used.contains(column.id.to_string().as_str()))
    {
        let raw = row
            .try_get_raw(column.physical_name.as_str())
            .map_err(crate::error::internal)?;
        let value = if raw.is_null() {
            String::new()
        } else {
            match raw.type_info().name() {
                "DATE" => storage::field::<jiff_sqlx::Date>(&row, &column.physical_name)?
                    .to_jiff()
                    .to_string(),
                "NUMERIC" => {
                    let currency = crate::column_types::row_currency::currency_on_row(&row, &column.field_type, column.currency.as_deref(), &column.row_currency)?;
                    column_text(
                        &row,
                        &column.physical_name,
                        &column.display_name,
                        Some(&column.field_type),
                        currency.as_deref(),
                        InstantText::Canonical,
                    )?
                }
                "INT8" => storage::field::<i64>(&row, &column.physical_name)?.to_string(),
                "INT4" => storage::field::<i32>(&row, &column.physical_name)?.to_string(),
                "BOOL" => storage::field::<bool>(&row, &column.physical_name)?.to_string(),
                "TEXT" | "VARCHAR" => storage::field::<String>(&row, &column.physical_name)?,
                _ => {
                    return Err(crate::i18n::status_args(
                        tonic::Code::InvalidArgument,
                        "server-template-52242becd766",
                        &[("v0", format!("{}", column.display_name))],
                    ));
                }
            }
        };
        physical.insert(column.physical_name.clone(), value);
    }
    let physical = PhysicalRow::from_storage(physical);
    let value = |id: &str| -> Result<String, Status> {
        let column = columns
            .iter()
            .find(|column| column.id.to_string() == id)
            .ok_or_else(|| {
                crate::i18n::status(tonic::Code::FailedPrecondition, "server-7c60abde7415")
            })?;
        Ok(physical
            .get(&column.physical_name)
            .cloned()
            .unwrap_or_default())
    };
    let posting = value(&workflow.posting_column_id)?;
    let operation: api::WorkflowOperation = model::choice(workflow.operation, "workflow operation")?;
    if posting != "true" {
        if stored.is_none() || (operation == api::WorkflowOperation::Post && stored.as_ref().is_some_and(|row| row.input.is_null())) {
            return Ok(());
        }
        if operation != api::WorkflowOperation::Post {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-eae5d57ac2de",
            ));
        }
    }
    let resolve = |mapping: &api::WorkflowValue| {
        if mapping.column_id.is_empty() {
            Ok(mapping.constant.clone())
        } else {
            value(&mapping.column_id)
        }
    };
    let mut values = BTreeMap::new();
    for mapping in &workflow.fields {
        values.insert(
            model::choice(mapping.field, "accounting field")?,
            resolve(
                mapping
                    .value
                    .as_ref()
                    .ok_or_else(|| crate::i18n::status(tonic::Code::DataLoss, "server-e5949db3c087"))?,
            )?,
        );
    }
    let evidence_and_lines = if posting == "true" {
        let accounting = storage::accounting_currency(&mut **tx, context.table.schema_id).await?;
        let lines = lines(&workflow, &accounting, resolve)?;
        let lines = priced(
            &mut **tx,
            context.table.schema_id,
            &accounting,
            &workflow,
            &values,
            lines,
        )
        .await?;
        let evidence = serde_json::to_value(command(&workflow, &values, lines.clone(), None)?)
            .map_err(crate::error::internal)?;
        Some((evidence, lines))
    } else {
        None
    };
    if let Some(row) = &stored {
        let input = &row.input;
        if evidence_and_lines.as_ref().is_some_and(|(evidence, _)| input == evidence) {
            return Ok(());
        }
        if operation != api::WorkflowOperation::Post {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-5e7058131fa2",
            ));
        }
    }
    let actor = context.actor_id.ok_or_else(|| {
        crate::i18n::status(tonic::Code::PermissionDenied, "server-3e3dfa22db5d")
    })?;
    let role: String = sqlx::query_scalar!("SELECT role FROM users WHERE id = $1", actor)
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
    let source = api::SourceRecord {
        table_id: table.to_string(),
        record_id: record.to_string(),
        revision: context.revision.to_string(),
    };
    let mut corrects = None;
    let mut reversal = None;
    if let Some(row) = &stored {
        let input = &row.input;
        let result: api::AccountingResult = serde_json::from_value(row.result.clone()).map_err(crate::error::internal)?;
        let Some(Output::Posting(previous)) = result.result else {
            return Err(crate::i18n::status(tonic::Code::DataLoss, "server-c9e5a39c1a46"));
        };
        let previous_id = model::id(&previous.id, "posting")?;
        corrects = Some(journal::correction_root(&mut **tx, context.table.schema_id, previous_id).await?);
        if !input.is_null() {
            authorize(&mut **tx, context.table.schema_id, &role, "se_postings", action::READ).await?;
            authorize(&mut **tx, context.table.schema_id, &role, "se_postings", action::INSERT).await?;
            let original_date = model::date(&previous.booked_on, "original booking date")?;
            let booked_on = match storage::require_open_date(&mut **tx, context.table.schema_id, original_date).await {
                Ok(_) => original_date,
                Err(error) if error.code() == tonic::Code::FailedPrecondition => {
                    model::date(values.get(&Field::Date).map(String::as_str).unwrap_or_default(), "booking date")?
                }
                Err(error) => return Err(error),
            };
            let reversed = journal::reverse_internal(&mut **tx, context.table.schema_id, actor, api::ReverseRequest {
                posting_id: previous.id,
                booked_on: booked_on.to_string(),
                document_number: values.get(&Field::Document).cloned().unwrap_or_default(),
                reason: if posting == "true" { "Source row corrected" } else { "Source row unposted" }.into(),
                ..Default::default()
            }).await?;
            let result = api::AccountingResult { result: Some(Output::Posting(reversed)) };
            if posting == "true" {
                enqueue(tx, context.table.profile_name, &result).await?;
            }
            reversal = Some(result);
        }
    }
    let (evidence, result) = match evidence_and_lines {
        Some((evidence, lines)) => {
            let result = execute_correcting(
                &mut **tx,
                context.table.schema_id,
                &role,
                actor,
                context.table.profile_name,
                command(&workflow, &values, lines, Some(source))?,
                corrects,
            ).await?;
            (evidence, result)
        }
        None => (Value::Null, reversal.ok_or_else(|| crate::i18n::status(tonic::Code::Internal, "server-692d3ee17981"))?),
    };
    enqueue(tx, context.table.profile_name, &result).await?;
    sqlx::query!(
        "INSERT INTO single_entry_workflow_postings (schema_id, table_id, record_id, source_revision, workflow_revision, input, result, created_by) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
        context.table.schema_id, table, record, context.revision, model::id(&workflow.revision, "workflow revision")?,
        evidence, serde_json::to_value(result).map_err(crate::error::internal)?, actor,
    ).execute(&mut **tx).await.map_err(crate::error::internal)?;
    Ok(())
}

pub(super) async fn enqueue(
    tx: &mut Transaction<'_, Postgres>,
    profile: &str,
    result: &api::AccountingResult,
) -> Result<(), Status> {
    let (table, id) = match result
        .result
        .as_ref()
        .ok_or_else(|| crate::i18n::status(tonic::Code::Internal, "server-52da8b06c7f4"))?
    {
        Output::Posting(value) => ("se_postings", &value.id),
        Output::Obligation(value) => ("se_obligations", &value.id),
    };
    crate::search::enqueue_search_index_job(
        tx,
        profile,
        table,
        model::id(id, "posted record")?,
        crate::search::SearchIndexOperation::Upsert,
    )
    .await
    .map_err(crate::error::internal)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn constant(value: &str) -> Option<api::WorkflowValue> {
        Some(api::WorkflowValue {
            constant: value.into(),
            ..Default::default()
        })
    }

    #[test]
    fn explicit_zero_amounts_are_kept_and_empty_lines_are_left_out() {
        let line = |amount_accounting: &str, amount: &str| api::WorkflowLine {
            target: api::LineTarget::Obligation as i32,
            item: constant("1"),
            amount_accounting: constant(amount_accounting),
            amount: constant(amount),
            negate: true,
            ..Default::default()
        };
        let workflow = api::TableWorkflow {
            lines: vec![line("12.50", "0"), line("0", ""), line("", "")],
            ..Default::default()
        };
        let result = lines(&workflow, "EUR", |value| Ok(value.constant.clone())).unwrap();
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].0.amount_accounting.as_ref().unwrap().amount, "-12.50");
        assert_eq!(
            result[0].1.map(|amount| amount.to_string()),
            Some("0".into()),
            "a change in accounting value only keeps its zero foreign amount"
        );
    }

    #[test]
    fn an_obligation_may_be_issued_before_its_opening_posting() {
        let mut values = BTreeMap::from([
            (Field::Date, "2026-01-01".to_string()),
            (Field::ObligationKind, "1".to_string()),
            (Field::Classification, "1".to_string()),
            (Field::Kind, "2".to_string()),
        ]);
        let workflow = api::TableWorkflow {
            operation: api::WorkflowOperation::SaveObligation as i32,
            ..Default::default()
        };
        let issued = |values: &BTreeMap<Field, String>| match command(
            &workflow,
            values,
            vec![api::PostingLine::default()],
            None,
        )
        .unwrap()
        .operation
        {
            Some(Operation::SaveObligation(request)) => (
                request.obligation.unwrap().issued_on,
                request.posting.unwrap().booked_on,
            ),
            _ => unreachable!(),
        };
        assert_eq!(issued(&values), ("2026-01-01".into(), "2026-01-01".into()));
        values.insert(Field::IssueDate, "2025-11-15".into());
        assert_eq!(issued(&values), ("2025-11-15".into(), "2026-01-01".into()));
    }

    #[sqlx::test(migrations = false)]
    async fn foreign_amounts_take_the_currency_of_their_item(pool: sqlx::PgPool) {
        use common::proto::kompress::common::Money;

        crate::db::migrate(&pool).await.unwrap();
        let schema: i64 =
            sqlx::query_scalar("INSERT INTO schemas (name, accounting_currency) VALUES ('books', 'EUR') RETURNING id")
                .fetch_one(&pool)
                .await
                .unwrap();
        let line: i64 = sqlx::query_scalar(
            "INSERT INTO se_form_lines (schema_id, statement, form_row, label, section) VALUES ($1, 'assets_and_liabilities', 900, 'Cash', 'asset') RETURNING id",
        )
        .bind(schema)
        .fetch_one(&pool)
        .await
        .unwrap();
        let cash: i64 = sqlx::query_scalar(
            "INSERT INTO se_cash_accounts (schema_id, name, kind, currency, line_id) VALUES ($1, 'Dollars', 'cash', 'USD', $2) RETURNING id",
        )
        .bind(schema)
        .bind(line)
        .fetch_one(&pool)
        .await
        .unwrap();

        let line = |target: api::LineTarget, item_id: String| api::PostingLine {
            target: target as i32,
            item_id,
            ..Default::default()
        };
        let lines = vec![
            (line(api::LineTarget::CashAccount, cash.to_string()), Some(Decimal::new(105, 1))),
            (line(api::LineTarget::Obligation, String::new()), Some(Decimal::new(3, 0))),
            (line(api::LineTarget::Category, "1".into()), None),
        ];
        let workflow = api::TableWorkflow {
            operation: api::WorkflowOperation::SaveObligation as i32,
            ..Default::default()
        };
        let values = BTreeMap::from([(Field::Currency, "CZK".to_string())]);
        let mut connection = pool.acquire().await.unwrap();
        let result = priced(&mut connection, schema, "EUR", &workflow, &values, lines)
            .await
            .unwrap();
        let money = |amount: &str, currency: &str| {
            Some(Money {
                amount: amount.into(),
                currency: currency.into(),
            })
        };
        // The cash account's own currency, and the new obligation's.
        assert_eq!(result[0].amount, money("10.50", "USD"));
        assert_eq!(result[1].amount, money("3.00", "CZK"));
        // A line without a foreign amount gets none.
        assert_eq!(result[2].amount, None);

        // Without an obligation being saved, an obligation line has no item.
        let post = api::TableWorkflow {
            operation: api::WorkflowOperation::Post as i32,
            ..Default::default()
        };
        let lines = vec![(line(api::LineTarget::Obligation, String::new()), Some(Decimal::ONE))];
        assert!(
            priced(&mut connection, schema, "EUR", &post, &values, lines)
                .await
                .is_err()
        );
    }

    #[sqlx::test(migrations = false)]
    #[serial_test::serial]
    async fn source_edits_append_root_linked_corrections(pool: sqlx::PgPool) {
        use crate::capabilities::contracts::TableContext;
        use jiff_sqlx::ToSqlx;

        crate::db::migrate(&pool).await.unwrap();
        if rbac::init_rbac(&pool).await.is_err() {
            rbac::reload(&pool).await.unwrap();
        }
        let actor: Uuid = sqlx::query_scalar("SELECT id FROM users WHERE username = 'superadmin'")
            .fetch_one(&pool).await.unwrap();
        let schema: i64 = sqlx::query_scalar("INSERT INTO schemas (name, accounting_currency) VALUES ('correction_books', 'EUR') RETURNING id")
            .fetch_one(&pool).await.unwrap();
        sqlx::query("CREATE SCHEMA correction_books").execute(&pool).await.unwrap();
        sqlx::query("CREATE TABLE correction_books.source (id BIGINT PRIMARY KEY, row_revision BIGINT NOT NULL, deleted BOOLEAN NOT NULL DEFAULT FALSE, posted BOOLEAN NOT NULL, amount TEXT NOT NULL)")
            .execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO correction_books.source VALUES (1, 1, FALSE, TRUE, '10')")
            .execute(&pool).await.unwrap();
        let mut table = 0;
        for name in ["source", "se_periods", "se_cash_accounts", "se_categories", "se_book_classes", "se_obligations", "se_postings", "se_stock"] {
            let id: i64 = sqlx::query_scalar("INSERT INTO table_definitions (schema_id, table_name, columns, indexes) VALUES ($1, $2, '[]', '[]') RETURNING id")
                .bind(schema).bind(name).fetch_one(&pool).await.unwrap();
            if name == "source" { table = id; }
        }
        let mut ids = Vec::new();
        for (ordinal, name, kind) in [(0, "posted", "boolean"), (1, "amount", "text")] {
            let id: i64 = sqlx::query_scalar("INSERT INTO table_definition_columns (table_definition_id, ordinal, physical_name, display_name, canonical_display_name, field_type) VALUES ($1, $2, $3, $3, $3, $4) RETURNING id")
                .bind(table).bind(ordinal).bind(name).bind(kind).fetch_one(&pool).await.unwrap();
            ids.push(id.to_string());
        }
        let period: i64 = sqlx::query_scalar("INSERT INTO se_periods (schema_id, starts_on, ends_on) VALUES ($1, $2, $3) RETURNING id")
            .bind(schema).bind("2026-01-01".parse::<jiff::civil::Date>().unwrap().to_sqlx())
            .bind("2026-12-31".parse::<jiff::civil::Date>().unwrap().to_sqlx())
            .fetch_one(&pool).await.unwrap();
        let category: i64 = sqlx::query_scalar("INSERT INTO se_categories (schema_id, name, kind) VALUES ($1, 'Income', 'income') RETURNING id")
            .bind(schema).fetch_one(&pool).await.unwrap();
        let mut workflow = api::TableWorkflow {
            table_id: table.to_string(), revision: "1".into(), enabled: true,
            operation: api::WorkflowOperation::Post as i32,
            posting_column_id: ids[0].clone(),
            fields: [(Field::Period, period.to_string()), (Field::Date, "2026-03-01".into()),
                (Field::Document, "DOC".into()), (Field::Description, "Source".into()),
                (Field::Kind, (api::PostingKind::Ordinary as i32).to_string())]
                .into_iter().map(|(field, value)| api::WorkflowMapping { field: field as i32, value: constant(&value) }).collect(),
            lines: vec![
                api::WorkflowLine { target: api::LineTarget::Transit as i32, item: constant("transfer"),
                    amount_accounting: Some(api::WorkflowValue { column_id: ids[1].clone(), ..Default::default() }), ..Default::default() },
                api::WorkflowLine { target: api::LineTarget::Category as i32, category_id: category.to_string(),
                    amount_accounting: Some(api::WorkflowValue { column_id: ids[1].clone(), ..Default::default() }), ..Default::default() },
            ],
        };
        sqlx::query("INSERT INTO single_entry_table_workflows (table_id, schema_id, revision, definition, changed_by) VALUES ($1, $2, 1, $3, $4)")
            .bind(table).bind(schema).bind(serde_json::to_value(&workflow).unwrap()).bind(actor).execute(&pool).await.unwrap();
        let mut tx = pool.begin().await.unwrap();
        let context = RowContext {
            pass: None,
            table: TableContext { schema_id: schema, profile_name: "correction_books", table_definition_id: table,
                table_name: "source", qualified_table: "correction_books.source" },
            result_refresh: false,
            mutation: RowMutation::Update, record_id: Some(1), revision: 1, actor_id: Some(actor),
            previous: None, changes: None, options: None,
        };
        for (amount, posted, count, history) in [("10", true, 1, 1), ("20", true, 3, 2),
            ("30", true, 5, 3), ("30", true, 5, 3), ("30", false, 6, 4),
            ("30", false, 6, 4), ("40", true, 7, 5)] {
            sqlx::query("UPDATE correction_books.source SET amount = $1, posted = $2 WHERE id = 1")
                .bind(amount).bind(posted).execute(&mut *tx).await.unwrap();
            row(&mut tx, RowPhase::AfterWrite, &context).await.unwrap();
            let entries: Vec<(i64, Option<i64>, Option<i64>)> = sqlx::query_as("SELECT id, reverses_posting_id, corrects_posting_id FROM se_postings WHERE schema_id = $1 ORDER BY id")
                .bind(schema).fetch_all(&mut *tx).await.unwrap();
            assert_eq!(entries.len(), count);
            assert_eq!(entries[0].2, None);
            for entry in &entries[1..] { assert_eq!(entry.2, Some(entries[0].0)); }
            if count >= 3 { assert_eq!(entries[1].1, Some(entries[0].0)); }
            if count >= 5 { assert_eq!(entries[3].1, Some(entries[2].0)); }
            if count >= 6 { assert_eq!(entries[5].1, Some(entries[4].0)); }
            let history_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM single_entry_workflow_postings WHERE table_id = $1")
                .bind(table).fetch_one(&mut *tx).await.unwrap();
            assert_eq!(history_count, history);
            let latest: Value = sqlx::query_scalar("SELECT input FROM single_entry_workflow_postings WHERE table_id = $1 ORDER BY id DESC LIMIT 1")
                .bind(table).fetch_one(&mut *tx).await.unwrap();
            assert_eq!(latest.is_null(), !posted);
            let amounts: Vec<Decimal> = sqlx::query_scalar("SELECT line.amount_accounting FROM se_posting_lines line JOIN se_postings posting ON posting.id = line.posting_id WHERE posting.schema_id = $1 AND line.transfer_reference IS NOT NULL ORDER BY posting.id")
                .bind(schema).fetch_all(&mut *tx).await.unwrap();
            let expected = [10, -10, 20, -20, 30, -30, 40];
            assert_eq!(amounts, expected[..count].iter().map(|value| Decimal::from(*value)).collect::<Vec<_>>());
        }
        let entries: Vec<i64> = sqlx::query_scalar("SELECT id FROM se_postings WHERE schema_id = $1 ORDER BY id")
            .bind(schema).fetch_all(&mut *tx).await.unwrap();
        let current = storage::posting(&mut *tx, schema, entries[6]).await.unwrap();
        let mut input = current.clone();
        input.id.clear();
        input.created_at.clear();
        let error = journal::post_correcting(&mut *tx, schema, "superadmin", actor, api::PostRequest {
            request_key: Uuid::new_v4().to_string(), posting: Some(input), ..Default::default()
        }, Some(entries[2])).await.unwrap_err();
        assert!(error.message().contains("root posting"));
        let closing = journal::record(&mut *tx, schema, "superadmin", actor, &api::Posting {
            period_id: period.to_string(), booked_on: "2026-12-31".into(),
            document_number: "CLOSE".into(), description: "Closing effect".into(),
            kind: api::PostingKind::Closing as i32, closes_posting_id: current.id.clone(),
            lines: vec![current.lines.iter().find(|line| line.target == api::LineTarget::Category as i32).unwrap().clone()],
            ..Default::default()
        }, None).await.unwrap();
        let reversed = journal::reverse(&mut *tx, schema, actor, api::ReverseRequest {
            request_key: Uuid::new_v4().to_string(), posting_id: current.id,
            booked_on: "2026-03-01".into(), document_number: "REV".into(), reason: "Correction".into(),
            ..Default::default()
        }).await.unwrap();
        let root: Option<i64> = sqlx::query_scalar("SELECT corrects_posting_id FROM se_postings WHERE id = $1")
            .bind(model::id(&reversed.id, "posting").unwrap()).fetch_one(&mut *tx).await.unwrap();
        assert_eq!(root, Some(entries[0]));
        let closing_root: Option<i64> = sqlx::query_scalar("SELECT corrects_posting_id FROM se_postings WHERE schema_id = $1 AND reverses_posting_id = $2")
            .bind(schema).bind(closing).fetch_one(&mut *tx).await.unwrap();
        assert_eq!(closing_root, Some(closing));

        let line: i64 = sqlx::query_scalar("INSERT INTO se_form_lines (schema_id, statement, form_row, label, section) VALUES ($1, 'assets_and_liabilities', 901, 'Receivables', 'asset') RETURNING id")
            .bind(schema).fetch_one(&mut *tx).await.unwrap();
        let class: i64 = sqlx::query_scalar("INSERT INTO se_book_classes (schema_id, name, book, line_id) VALUES ($1, 'Receivables', 'receivable', $2) RETURNING id")
            .bind(schema).bind(line).fetch_one(&mut *tx).await.unwrap();
        workflow.operation = api::WorkflowOperation::SaveObligation as i32;
        for (field, value) in [(Field::ObligationKind, "1".into()), (Field::Classification, class.to_string()),
            (Field::Currency, "EUR".into()), (Field::Counterparty, "Customer".into()), (Field::DueDate, "2026-03-31".into())] {
            workflow.fields.push(api::WorkflowMapping { field: field as i32, value: constant(&value) });
        }
        workflow.lines = vec![api::WorkflowLine {
            target: api::LineTarget::Obligation as i32,
            amount_accounting: Some(api::WorkflowValue { column_id: ids[1].clone(), ..Default::default() }),
            ..Default::default()
        }];
        sqlx::query("UPDATE single_entry_table_workflows SET definition = $1 WHERE table_id = $2")
            .bind(serde_json::to_value(workflow).unwrap()).bind(table).execute(&mut *tx).await.unwrap();
        sqlx::query("INSERT INTO correction_books.source VALUES (2, 1, FALSE, TRUE, '50')").execute(&mut *tx).await.unwrap();
        let obligation_context = RowContext { record_id: Some(2), ..context };
        row(&mut tx, RowPhase::AfterWrite, &obligation_context).await.unwrap();
        sqlx::query("UPDATE correction_books.source SET amount = '60' WHERE id = 2").execute(&mut *tx).await.unwrap();
        let error = row(&mut tx, RowPhase::AfterWrite, &obligation_context).await.unwrap_err();
        assert_eq!(error.message(), "Posted accounting values cannot be overwritten; record a reversal or a correcting document");
        sqlx::query("UPDATE correction_books.source SET posted = FALSE WHERE id = 2").execute(&mut *tx).await.unwrap();
        let error = row(&mut tx, RowPhase::AfterWrite, &obligation_context).await.unwrap_err();
        assert_eq!(error.message(), "This row was posted; use a reversal or correcting document");
        tx.rollback().await.unwrap();
    }
}
