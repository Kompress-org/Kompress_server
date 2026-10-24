use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Mutex};

use common::proto::komp_ac::bank_reconciliation as api;
use common::proto::komp_ac::tables_data::{DeleteTableDataRequest, PutTableDataRequest};
use common::proto::komp_ac::common::CellValue;
use prost::Message;
use sqlx::{PgConnection, PgPool, Postgres, Transaction};
use tokio::sync::mpsc;
use uuid::Uuid;

use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::column_mapping::load_table_column_mappings;
use crate::catalog::shared::row_data::ColumnNames;
use crate::column_types::money as amounts;
use crate::search::IndexCommand;
use crate::tables_data::grpc::UserTablePreferences;
use crate::tables_data::operations::computed_value::ComputedValues;
use crate::tables_data::operations::post_table_data::{IncomingRow, TransactionalInsert};
use crate::tables_data::operations::row_batch::RowBatch;
use crate::tables_data::retry::{
    TRANSACTION_MAX_ATTEMPTS, is_retryable_transaction_failure, wait_before_transaction_retry,
};
use tonic::Status;

use crate::capabilities::contracts::{RowContext, RowMutation, RowPhase};

use super::{bindings, model, storage, tables};

/// Row options of the bank editor's save. Row hooks only record the bindings
/// such writes touch, and `rows_written` checks, revises and audits each of
/// them once before commit. `save_batch` creates one per attempt.
///
/// Unlike other module options, this one changes during the write, so it must
/// never be reused across attempts. If another module starts using
/// `RowBatch`, replace it by passing the written rows to `rows_written`. Those
/// rows must then also carry the previous binding of a moved source, which
/// today only the source hook sees.
#[derive(Default)]
pub(crate) struct Deferred {
    bindings: Mutex<BTreeMap<(i64, i64), Uuid>>,
}

impl Deferred {
    fn record<O>(&self, context: &RowContext<'_, O>, binding: i64) -> Result<(), Status> {
        let actor = actor(context)?;
        self.bindings
            .lock()
            .map_err(|_| crate::error::internal("Deferred bank checks are poisoned"))?
            .insert((context.table.schema_id, binding), actor);
        Ok(())
    }
}

const ACCOUNT_IDENTITY: &str = "bank_binding_accounts_identity";

/// Validates a `bank_bindings` row write and records the IBAN and currency of
/// its account row, which imports use to find the binding of a statement.
pub(super) async fn binding(
    tx: &mut Transaction<'_, Postgres>,
    phase: RowPhase,
    context: &RowContext<'_, Deferred>,
) -> Result<(), Status> {
    let schema = context.table.schema_id;
    if phase == RowPhase::BeforeWrite {
        storage::lock(&mut **tx, schema).await?;
        if context.mutation == RowMutation::Delete
            && has_history(&mut **tx, schema, record_id(context)?).await?
        {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-93d6cb668ca0",
            ));
        }
        if context.mutation == RowMutation::Delete {
            let has_sources: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM bank_binding_sources WHERE schema_id = $1 AND binding_id = $2 AND NOT deleted)",
            )
            .bind(schema)
            .bind(record_id(context)?)
            .fetch_one(&mut **tx)
            .await
            .map_err(crate::error::internal)?;
            if has_sources {
                return Err(crate::i18n::status(
                    tonic::Code::FailedPrecondition,
                    "server-6fcfca65398c",
                ));
            }
        }
        return Ok(());
    }
    let id = record_id(context)?;
    if context.mutation == RowMutation::Delete {
        sqlx::query("DELETE FROM bank_binding_accounts WHERE schema_id = $1 AND binding_id = $2")
            .bind(schema)
            .bind(id)
            .execute(&mut **tx)
            .await
            .map_err(crate::error::internal)?;
        return audit(tx, context, id, &[]).await;
    }
    let mut binding = storage::binding(&mut **tx, schema, &id.to_string()).await?;
    let recorded = (binding.iban.clone(), binding.currency.clone());
    bindings::validate_account(&mut **tx, schema, None, &mut binding).await?;
    if context.options.is_none() {
        for mapping in &binding.sources {
            bindings::validate_source(&mut **tx, schema, None, &binding, mapping).await?;
        }
    }
    // `previous` only holds the columns this write changed.
    let account = [
        ("account_table_id", model::id(&binding.account_table_id)?),
        ("account_row_id", model::id(&binding.account_row_id)?),
    ];
    let replaced = context.previous.is_some_and(|previous| {
        account
            .into_iter()
            .any(|(column, value)| previous.get(column).is_some_and(|old| *old != Cell::Integer(value)))
    }) || (binding.iban.as_str(), binding.currency.as_str())
        != (recorded.0.as_str(), recorded.1.as_str());
    if context.mutation == RowMutation::Update
        && replaced
        && has_history(&mut **tx, schema, id).await?
    {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-9c22df4e4b8e",
        ));
    }
    sqlx::query(
        "INSERT INTO bank_binding_accounts (binding_id, schema_id, iban, currency) VALUES ($1, $2, $3, $4)
         ON CONFLICT (binding_id) DO UPDATE SET iban = EXCLUDED.iban, currency = EXCLUDED.currency",
    )
    .bind(id)
    .bind(schema)
    .bind(&binding.iban)
    .bind(&binding.currency)
    .execute(&mut **tx)
    .await
    .map_err(|error| match error.as_database_error() {
        Some(database)
            if database.code().as_deref() == Some("23505")
                && database.constraint() == Some(ACCOUNT_IDENTITY) =>
        {
            crate::i18n::status(tonic::Code::AlreadyExists, "server-61aba4aaec72")
        }
        _ => crate::error::internal(error),
    })?;
    if let Some(deferred) = context.options {
        return deferred.record(context, id);
    }
    // Read again now that the account is recorded: the opening balance is
    // money only once its currency is known.
    let binding = storage::binding(&mut **tx, schema, &id.to_string()).await?;
    audit(tx, context, id, &binding.encode_to_vec()).await
}

/// Validates a `bank_binding_sources` row against its binding. Imports pin the
/// binding revision, so every source change also advances that revision.
pub(super) async fn source(
    tx: &mut Transaction<'_, Postgres>,
    phase: RowPhase,
    context: &RowContext<'_, Deferred>,
) -> Result<(), Status> {
    let schema = context.table.schema_id;
    if phase == RowPhase::BeforeWrite {
        return storage::lock(&mut **tx, schema).await;
    }
    let id = record_id(context)?;
    if context.mutation != RowMutation::Insert {
        guard_matched_source(tx, context, id).await?;
    }
    let owner: i64 = sqlx::query_scalar(
        "SELECT binding_id FROM bank_binding_sources WHERE schema_id = $1 AND id = $2",
    )
    .bind(schema)
    .bind(id)
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    let mut owners = vec![owner];
    if let Some(previous) = context
        .previous
        .and_then(|previous| previous.get("binding_id"))
        .and_then(Cell::link_id)
        .filter(|previous| *previous != owner)
    {
        owners.push(previous);
    }
    if let Some(deferred) = context.options {
        for owner in owners {
            deferred.record(context, owner)?;
        }
        return Ok(());
    }
    if context.mutation != RowMutation::Delete {
        let mut binding = storage::binding(&mut **tx, schema, &owner.to_string()).await?;
        bindings::validate_account(&mut **tx, schema, None, &mut binding).await?;
        let mapping = binding
            .sources
            .iter()
            .find(|source| source.id == id.to_string())
            .cloned()
            .ok_or_else(|| crate::error::internal("Saved bank source is missing"))?;
        bindings::validate_source(&mut **tx, schema, None, &binding, &mapping).await?;
    }
    // The revision trigger advances `row_revision` on every update.
    sqlx::query(
        "UPDATE bank_bindings SET row_revision = row_revision WHERE schema_id = $1 AND id = ANY($2)",
    )
    .bind(schema)
    .bind(&owners)
    .execute(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    for owner in owners {
        let binding = storage::binding(&mut **tx, schema, &owner.to_string()).await?;
        audit(tx, context, owner, &binding.encode_to_vec()).await?;
    }
    Ok(())
}

/// Confirmed matches were made against the amounts this source read, so it
/// keeps its binding, table, kind, amount, currency and flow, and stays,
/// until they are reversed. `previous` only holds the columns this write changed.
async fn guard_matched_source(
    tx: &mut Transaction<'_, Postgres>,
    context: &RowContext<'_, Deferred>,
    id: i64,
) -> Result<(), Status> {
    let schema = context.table.schema_id;
    let (binding, table, kind, amount, credit, currency, flow): (
        i64,
        i64,
        String,
        i64,
        Option<i64>,
        Option<i64>,
        String,
    ) = sqlx::query_as(
        "SELECT binding_id, table_id, kind, amount_column_id, credit_column_id, currency_column_id, flow
         FROM bank_binding_sources WHERE schema_id = $1 AND id = $2",
    )
    .bind(schema)
    .bind(id)
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    let optional = |value: Option<i64>| value.map_or(Cell::Empty, Cell::Integer);
    let current = [
        ("binding_id", Cell::Link { id: binding, version: None }),
        ("table_id", Cell::Integer(table)),
        ("kind", Cell::Text(kind)),
        ("amount_column_id", Cell::Integer(amount)),
        ("credit_column_id", optional(credit)),
        ("currency_column_id", optional(currency)),
        ("flow", Cell::Text(flow)),
    ];
    let previous = |column: &str| context.previous.and_then(|previous| previous.get(column));
    let changed = context.mutation == RowMutation::Delete
        || current
            .iter()
            .any(|(column, value)| previous(column).is_some_and(|old| !old.same_value(value)));
    if !changed {
        return Ok(());
    }
    let id_before = |column: &str, current: i64| match previous(column) {
        Some(Cell::Link { id, .. }) if column == "binding_id" => Ok(*id),
        Some(Cell::Integer(id)) if column != "binding_id" => Ok(*id),
        Some(_) => Err(crate::error::internal(format!("Bank source {column} is not a row id"))),
        None => Ok(current),
    };
    let matched: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM bank_allocations allocation
            JOIN bank_matches matching ON matching.id = allocation.match_id AND matching.schema_id = allocation.schema_id
            JOIN bank_entries entry ON entry.id = matching.entry_id
            WHERE allocation.schema_id = $1 AND entry.binding_id = $2 AND allocation.table_id = $3 AND matching.state = $4)",
    )
    .bind(schema)
    .bind(id_before("binding_id", binding)?)
    .bind(id_before("table_id", table)?)
    .bind(api::MatchState::Confirmed as i32)
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    if matched {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-bank-matched-source-locked",
        ));
    }
    Ok(())
}

/// Checks every binding that deferred writes touched, with all its sources,
/// then advances its revision and audits it once, as the row hooks do after a
/// single write.
pub(super) async fn rows_written(
    tx: &mut Transaction<'_, Postgres>,
    deferred: &Deferred,
) -> Result<(), Status> {
    let touched = {
        let mut bindings = deferred
            .bindings
            .lock()
            .map_err(|_| crate::error::internal("Deferred bank checks are poisoned"))?;
        std::mem::take(&mut *bindings)
    };
    for ((schema, id), actor) in touched {
        let live: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM bank_bindings WHERE schema_id = $1 AND id = $2 AND NOT deleted)",
        )
        .bind(schema)
        .bind(id)
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        if !live {
            continue;
        }
        let mut binding = storage::binding(&mut **tx, schema, &id.to_string()).await?;
        bindings::validate_account(&mut **tx, schema, None, &mut binding).await?;
        for mapping in &binding.sources {
            bindings::validate_source(&mut **tx, schema, None, &binding, mapping).await?;
        }
        // The revision trigger advances `row_revision` on every update.
        sqlx::query("UPDATE bank_bindings SET row_revision = row_revision WHERE schema_id = $1 AND id = $2")
            .bind(schema)
            .bind(id)
            .execute(&mut **tx)
            .await
            .map_err(crate::error::internal)?;
        let binding = storage::binding(&mut **tx, schema, &id.to_string()).await?;
        storage::audit(
            &mut **tx, schema, id, None, None, actor, storage::AuditAction::BindingSaved,
            "", &binding.encode_to_vec(),
        ).await?;
    }
    Ok(())
}

/// Imports and reconciliation runs are kept for the bound account, so a binding
/// with either can neither be deleted nor moved to another account.
async fn has_history(connection: &mut PgConnection, schema: i64, id: i64) -> Result<bool, Status> {
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM bank_imports WHERE schema_id = $1 AND binding_id = $2)
         OR EXISTS (SELECT 1 FROM bank_reconciliation_runs WHERE schema_id = $1 AND binding_id = $2)",
    )
    .bind(schema)
    .bind(id)
    .fetch_one(connection)
    .await
    .map_err(crate::error::internal)
}

async fn audit<O>(
    tx: &mut Transaction<'_, Postgres>,
    context: &RowContext<'_, O>,
    binding: i64,
    evidence: &[u8],
) -> Result<(), Status> {
    let actor = actor(context)?;
    storage::audit(
        &mut **tx,
        context.table.schema_id,
        binding,
        None,
        None,
        actor,
        storage::AuditAction::BindingSaved,
        "",
        evidence,
    )
    .await
}

fn actor<O>(context: &RowContext<'_, O>) -> Result<Uuid, Status> {
    context
        .actor_id
        .ok_or_else(|| crate::i18n::status(tonic::Code::Unauthenticated, "server-c3b92336012f"))
}

fn record_id<O>(context: &RowContext<'_, O>) -> Result<i64, Status> {
    context
        .record_id
        .ok_or_else(|| crate::error::internal("Bank configuration row identity is missing"))
}


fn batch_options() -> crate::capabilities::RowOptions {
    crate::capabilities::RowOptions::new(
        crate::capabilities::ModuleRowOptions {
            bank_reconciliation: Some(Arc::new(Deferred::default())),
            ..Default::default()
        },
        b"bank-configuration-batch:v1".to_vec(),
    )
}

fn validate_batch_sources(binding: &api::Binding) -> Result<(), Status> {
    if !(1..=32).contains(&binding.sources.len()) {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-69714da7f7ef",
        ));
    }
    let mut sources = HashSet::new();
    let mut identities = HashSet::new();
    for source in &binding.sources {
        let kind = model::kind(source.kind)?;
        model::flow(source.flow)?;
        let table = model::id(&source.table_id)?;
        if !sources.insert((kind, table)) {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-d8dbdff634e7",
            ));
        }
        if !source.id.is_empty() && !identities.insert(model::id(&source.id)?) {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument, "server-79759934508a",
            ));
        }
    }
    Ok(())
}

/// An optional column id of the bank editor: empty means none, stored as NULL.
fn optional(value: &str) -> Result<Cell, Status> {
    if value.is_empty() {
        return Ok(Cell::Empty);
    }
    model::id(value).map(Cell::Integer)
}

async fn public_record<const N: usize>(
    pool: &PgPool,
    profile: &str,
    table: &str,
    fields: [(&str, Cell); N],
) -> Result<HashMap<String, CellValue>, Status> {
    let resolved = crate::catalog::shared::table_resolution::resolve_visible_table(
        pool, profile, table,
    ).await?;
    let columns: serde_json::Value = sqlx::query_scalar(
        "SELECT columns FROM table_definitions WHERE id = $1",
    )
    .bind(resolved.table_definition_id)
    .fetch_one(pool)
    .await
    .map_err(crate::error::internal)?;
    let columns: Vec<common::proto::komp_ac::table_definition::ColumnDefinition> =
        serde_json::from_value(columns).map_err(crate::error::internal)?;
    let mappings = load_table_column_mappings(pool, resolved.table_definition_id, &columns)
        .await
        .map_err(crate::error::internal)?;
    let names = ColumnNames::from_mappings(&mappings)?;
    let aliases = crate::catalog::shared::option_aliases::load_output_aliases(
        pool, resolved.table_definition_id,
    ).await?;
    public_record_data(fields, &names, &aliases)
}

fn public_record_data<const N: usize>(
    fields: [(&str, Cell); N],
    names: &ColumnNames,
    aliases: &crate::catalog::shared::option_aliases::OutputAliases,
) -> Result<HashMap<String, CellValue>, Status> {
    let mut data = HashMap::new();
    for (physical, value) in fields {
        let name = names.alias(physical)?.to_string();
        // Option columns are written under the names the table shows.
        let value = match value {
            Cell::Text(text) => Cell::Text(
                aliases
                    .get(&name)
                    .and_then(|values| values.get(&text))
                    .cloned()
                    .unwrap_or(text),
            ),
            value => value,
        };
        data.insert(name, value.to_proto());
    }
    Ok(data)
}

async fn binding_record(
    pool: &PgPool,
    profile: &str,
    binding: &api::Binding,
) -> Result<HashMap<String, CellValue>, Status> {
    let bank = match api::Bank::try_from(binding.bank) {
        Ok(api::Bank::Vub) => "vub",
        Ok(api::Bank::Slsp) => "slsp",
        Ok(api::Bank::Tatra) => "tatra",
        Ok(api::Bank::Csob) => "csob",
        Ok(api::Bank::Unicredit) => "unicredit",
        Ok(api::Bank::Fio) => "fio",
        Ok(api::Bank::Prima) => "prima",
        Ok(api::Bank::Other) => "other",
        _ => return Err(crate::i18n::status(
            tonic::Code::InvalidArgument, "server-60873cd259c1",
        )),
    };
    // Stored as given; its currency is checked against the account's once the
    // account is recorded.
    let opening = amounts::read_money_proto(binding.ledger_opening_balance.as_ref())?;
    public_record(pool, profile, tables::BINDINGS, [
        ("name", Cell::Text(binding.name.clone())),
        ("bank", Cell::Text(bank.to_string())),
        ("account_table_id", Cell::Integer(model::id(&binding.account_table_id)?)),
        ("account_row_id", Cell::Integer(model::id(&binding.account_row_id)?)),
        ("iban_column_id", Cell::Integer(model::id(&binding.iban_column_id)?)),
        ("currency_column_id", Cell::Integer(model::id(&binding.currency_column_id)?)),
        ("account_link_column_id", optional(&binding.account_link_column_id)?),
        ("ledger_start_date", Cell::Temporal(model::date(&binding.ledger_start_date)?.to_string())),
        ("ledger_opening_balance", Cell::Decimal(*opening.amount())),
    ]).await
}

async fn source_record(
    pool: &PgPool,
    profile: &str,
    binding_id: i64,
    source: &api::SourceBinding,
) -> Result<HashMap<String, CellValue>, Status> {
    let kind = match model::kind(source.kind)? {
        api::SourceKind::Payment => "payment",
        api::SourceKind::Invoice => "invoice",
        api::SourceKind::Ledger => "ledger",
        api::SourceKind::Unspecified => unreachable!(),
    };
    let flow = match model::flow(source.flow)? {
        api::Flow::Signed => "signed",
        api::Flow::Incoming => "incoming",
        api::Flow::Outgoing => "outgoing",
        api::Flow::DebitCredit => "debit_credit",
        api::Flow::Unspecified => unreachable!(),
    };
    public_record(pool, profile, tables::SOURCES, [
        ("binding_id", Cell::Link { id: binding_id, version: None }),
        ("kind", Cell::Text(kind.to_string())),
        ("table_id", Cell::Integer(model::id(&source.table_id)?)),
        ("amount_column_id", Cell::Integer(model::id(&source.amount_column_id)?)),
        ("credit_column_id", optional(&source.credit_column_id)?),
        ("date_column_id", Cell::Integer(model::id(&source.date_column_id)?)),
        ("reference_column_id", optional(&source.reference_column_id)?),
        ("counterparty_column_id", optional(&source.counterparty_column_id)?),
        ("account_column_id", optional(&source.account_column_id)?),
        ("currency_column_id", optional(&source.currency_column_id)?),
        ("flow", Cell::Text(flow.to_string())),
    ]).await
}

/// Saves the binding and its sources in one batch and returns the binding id.
pub(super) async fn save_batch(
    pool: &PgPool,
    indexer: &mpsc::Sender<IndexCommand>,
    profile: &str,
    role: &str,
    actor: Uuid,
    draft: api::Binding,
    affected_profiles: &[String],
) -> Result<i64, Status> {
    validate_batch_sources(&draft)?;
    let preferences = crate::tables_data::grpc::load_user_table_preferences(pool, actor).await?;
    for attempt in 1..=TRANSACTION_MAX_ATTEMPTS {
        let result = async {
            let mut batch = RowBatch::begin(pool, indexer, batch_options()).await?;
            let id = save_batch_attempt(
                pool, &mut batch, profile, role, actor, &draft, affected_profiles, &preferences,
            ).await?;
            batch.commit().await?;
            Ok(id)
        }.await;
        match result {
            Err(status)
                if attempt < TRANSACTION_MAX_ATTEMPTS
                    && is_retryable_transaction_failure(&status) =>
            {
                tracing::warn!(attempt, "Retrying bank configuration save");
                wait_before_transaction_retry(attempt).await;
            }
            result => return result,
        }
    }
    Err(crate::error::internal(
        "Bank configuration save retry loop exhausted",
    ))
}

#[allow(clippy::too_many_arguments)]
async fn save_batch_attempt(
    pool: &PgPool,
    batch: &mut RowBatch<'_>,
    profile: &str,
    role: &str,
    actor: Uuid,
    draft: &api::Binding,
    affected_profiles: &[String],
    preferences: &UserTablePreferences,
) -> Result<i64, Status> {
    let schema = storage::profile(batch.connection(), profile).await?;
    storage::lock(batch.connection(), schema).await?;
    let previous = if draft.id.is_empty() {
        if draft.sources.iter().any(|source| !source.id.is_empty()) {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument, "server-a0e2d2cfc837",
            ));
        }
        None
    } else {
        let previous = storage::binding(batch.connection(), schema, &draft.id).await?;
        if previous.revision != draft.revision {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition, "server-8991192d1d66",
            ));
        }
        for source in draft.sources.iter().filter(|source| !source.id.is_empty()) {
            if !previous.sources.iter().any(|old| {
                old.id == source.id && old.revision == source.revision
            }) {
                return Err(crate::i18n::status(
                    tonic::Code::FailedPrecondition, "server-8991192d1d66",
                ));
            }
        }
        Some(previous)
    };
    let data = binding_record(pool, profile, draft).await?;
    let id = if draft.id.is_empty() {
        batch.insert(TransactionalInsert {
            profile_name: profile.to_string(),
            table_name: tables::BINDINGS.to_string(),
            row: IncomingRow::Public(data),
            computed: ComputedValues::Supplied,
            actor,
            user_timezone: preferences.timezone.clone(),
            phone_country: Some(preferences.phone_country.clone()),
        }).await?
    } else {
        let id = model::id(&draft.id)?;
        batch.update(
            PutTableDataRequest {
                profile_name: profile.to_string(),
                table_name: tables::BINDINGS.to_string(),
                id,
                data,
                expected_revision: model::id(&draft.revision)?,
            }, actor, &preferences.timezone, Some(&preferences.phone_country),
            true, affected_profiles,
        ).await?;
        id
    };
    if let Some(previous) = &previous {
        for source in previous.sources.iter().filter(|old| {
            !draft.sources.iter().any(|source| source.id == old.id)
        }) {
            batch.delete(DeleteTableDataRequest {
                profile_name: profile.to_string(), table_name: tables::SOURCES.to_string(),
                record_id: model::id(&source.id)?, expected_revision: model::id(&source.revision)?,
            }, actor).await?;
        }
    }
    for source in &draft.sources {
        if previous.as_ref().is_some_and(|binding| {
            binding.sources.iter().any(|saved| saved == source)
        }) {
            continue;
        }
        let data = source_record(pool, profile, id, source).await?;
        if source.id.is_empty() {
            batch.insert(TransactionalInsert {
                profile_name: profile.to_string(), table_name: tables::SOURCES.to_string(),
                row: IncomingRow::Public(data), computed: ComputedValues::Supplied,
                actor, user_timezone: preferences.timezone.clone(),
                phone_country: Some(preferences.phone_country.clone()),
            }).await?;
        } else {
            batch.update(
                PutTableDataRequest {
                    profile_name: profile.to_string(), table_name: tables::SOURCES.to_string(),
                    id: model::id(&source.id)?, data, expected_revision: model::id(&source.revision)?,
                }, actor, &preferences.timezone, Some(&preferences.phone_country),
                false, &[],
            ).await?;
        }
    }
    // Row writes check structure only; the editor's role must also be able to
    // read every table the binding uses.
    let saved = storage::binding(batch.connection(), schema, &id.to_string()).await?;
    bindings::authorize_tables(batch.connection(), schema, role, &saved).await?;
    amounts::read_money_proto_in(draft.ledger_opening_balance.as_ref(), &saved.currency)?;
    Ok(id)
}


#[cfg(test)]
mod tests {
    use super::*;

    fn source(id: &str, table: &str) -> api::SourceBinding {
        api::SourceBinding {
            id: id.to_string(),
            table_id: table.to_string(),
            kind: api::SourceKind::Invoice as i32,
            flow: api::Flow::Incoming as i32,
            ..Default::default()
        }
    }

    #[test]
    fn atomic_source_validation_accepts_swaps_and_rejects_final_duplicates() {
        let mut binding = api::Binding {
            sources: vec![source("1", "42"), source("2", "43")],
            ..Default::default()
        };
        assert!(validate_batch_sources(&binding).is_ok());
        binding.sources[0].table_id = "43".into();
        binding.sources[1].table_id = "42".into();
        assert!(validate_batch_sources(&binding).is_ok());
        binding.sources[1].table_id = "43".into();
        assert_eq!(validate_batch_sources(&binding).unwrap_err().code(), tonic::Code::InvalidArgument);
        binding.sources[1].kind = api::SourceKind::Payment as i32;
        assert!(validate_batch_sources(&binding).is_ok());
        binding.sources[1].id = "1".into();
        assert!(validate_batch_sources(&binding).is_err());
        binding.sources[1].id = "2".into();
        binding.sources[1].flow = 99;
        assert!(validate_batch_sources(&binding).is_err());
    }

    #[test]
    fn atomic_source_validation_requires_a_complete_configuration() {
        let mut binding = api::Binding::default();
        assert!(validate_batch_sources(&binding).is_err());
        binding.sources = (1..=32).map(|id| source(&id.to_string(), &id.to_string())).collect();
        assert!(validate_batch_sources(&binding).is_ok());
        binding.sources.push(source("33", "33"));
        assert!(validate_batch_sources(&binding).is_err());
    }

    #[test]
    fn atomic_records_resolve_renamed_and_physical_looking_aliases() {
        let mut names = ColumnNames::default();
        names.insert("bank", "name").unwrap();
        names.insert("Bank choice", "bank").unwrap();
        let aliases = HashMap::from([("Bank choice".into(), HashMap::from([
            ("other".into(), "My bank".into()),
        ]))]);
        let data = public_record_data(
            [("name", Cell::Text("Business account".into())), ("bank", Cell::Text("other".into()))],
            &names,
            &aliases,
        ).unwrap();
        assert_eq!(data["bank"], Cell::Text("Business account".into()).to_proto());
        assert_eq!(data["Bank choice"], Cell::Text("My bank".into()).to_proto());
        let physical = crate::catalog::shared::row_data::PhysicalRow::from_public(
            data, &names, &[],
        ).unwrap();
        assert_eq!(physical["name"], Cell::Text("Business account".into()).to_proto());
        assert!(public_record_data([("unknown", Cell::Text("value".into()))], &names, &aliases).is_err());
        names.insert("Link", "account_link_column_id").unwrap();
        let empty = public_record_data([("account_link_column_id", optional("").unwrap())], &names, &aliases)
            .unwrap();
        assert_eq!(empty["Link"], Cell::Empty.to_proto());
        assert!(names.insert("BANK", "another_column").is_err());
    }
}
