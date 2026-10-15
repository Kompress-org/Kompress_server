use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use common::proto::komp_ac::bank_reconciliation as api;
use common::proto::komp_ac::tables_data::{DeleteTableDataRequest, PutTableDataRequest};
use prost::Message;
use prost_types::{Value, value::Kind};
use sqlx::{PgConnection, PgPool, Postgres, Transaction};
use tokio::sync::mpsc;
use uuid::Uuid;

use crate::catalog::shared::column_mapping::load_table_column_mappings;
use crate::catalog::shared::row_data::ColumnNames;
use crate::search::{IndexCommand, IndexCommandData, notify_indexer};
use crate::tables_data::operations::computed_value::ComputedValues;
use crate::tables_data::operations::delete_table_data::delete_row_in_transaction;
use crate::tables_data::operations::link_display::LinkDisplayCache;
use crate::tables_data::operations::post_table_data::{
    IncomingRow, TransactionalInsert, insert_row_in_transaction_with_options,
};
use crate::tables_data::operations::put_table_data::update_row_in_transaction;
use tonic::Status;

use crate::capabilities::contracts::{RowContext, RowMutation, RowPhase};

use super::{bindings, model, storage, tables};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum WriteMode {
    Batch,
}

const ACCOUNT_IDENTITY: &str = "bank_binding_accounts_identity";

/// Validates a `bank_bindings` row write and records the IBAN and currency of
/// its account row, which imports use to find the binding of a statement.
pub(super) async fn binding(
    tx: &mut Transaction<'_, Postgres>,
    phase: RowPhase,
    context: &RowContext<'_, WriteMode>,
) -> Result<(), Status> {
    let schema = context.table.schema_id;
    if phase == RowPhase::BeforeWrite {
        storage::lock(&mut **tx, schema).await?;
        if context.mutation == RowMutation::Delete
            && has_history(&mut **tx, schema, record_id(context)?).await?
        {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-5b0e2c7d9a41",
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
                    "server-4b2d8d0941a7",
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
    if context.options != Some(&WriteMode::Batch) {
        for mapping in &binding.sources {
            bindings::validate_source(&mut **tx, schema, None, &binding, mapping).await?;
        }
    }
    // `previous` only holds the columns this write changed.
    let replaced = context.previous.is_some_and(|previous| {
        [
            ("account_table_id", &binding.account_table_id),
            ("account_row_id", &binding.account_row_id),
        ]
        .into_iter()
        .any(|(column, value)| previous.get(column).is_some_and(|old| old != value))
    }) || (binding.iban.as_str(), binding.currency.as_str())
        != (recorded.0.as_str(), recorded.1.as_str());
    if context.mutation == RowMutation::Update
        && replaced
        && has_history(&mut **tx, schema, id).await?
    {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-a8941359d0e1",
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
            crate::i18n::status(tonic::Code::AlreadyExists, "server-9c4a1f6e3b27")
        }
        _ => crate::error::internal(error),
    })?;
    if context.options == Some(&WriteMode::Batch) {
        return Ok(());
    }
    audit(tx, context, id, &binding.encode_to_vec()).await
}

/// Validates a `bank_binding_sources` row against its binding. Imports pin the
/// binding revision, so every source change also advances that revision.
pub(super) async fn source(
    tx: &mut Transaction<'_, Postgres>,
    phase: RowPhase,
    context: &RowContext<'_, WriteMode>,
) -> Result<(), Status> {
    let schema = context.table.schema_id;
    if phase == RowPhase::BeforeWrite {
        return storage::lock(&mut **tx, schema).await;
    }
    if context.options == Some(&WriteMode::Batch) {
        return Ok(());
    }
    let id = record_id(context)?;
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
        .and_then(|value| value.parse::<i64>().ok())
        .filter(|previous| *previous != owner)
    {
        owners.push(previous);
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

async fn has_history(connection: &mut PgConnection, schema: i64, id: i64) -> Result<bool, Status> {
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM bank_imports WHERE schema_id = $1 AND binding_id = $2)",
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
    let actor = context
        .actor_id
        .ok_or_else(|| crate::i18n::status(tonic::Code::Unauthenticated, "server-e83d5a0c7f12"))?;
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

fn record_id<O>(context: &RowContext<'_, O>) -> Result<i64, Status> {
    context
        .record_id
        .ok_or_else(|| crate::error::internal("Bank configuration row identity is missing"))
}


fn batch_options() -> crate::capabilities::RowOptions {
    crate::capabilities::RowOptions::new(
        crate::capabilities::ModuleRowOptions {
            bank_reconciliation: Some(Arc::new(WriteMode::Batch)),
            ..Default::default()
        },
        b"bank-configuration-batch:v1".to_vec(),
    )
}

fn validate_batch_sources(binding: &api::Binding) -> Result<(), Status> {
    if !(1..=32).contains(&binding.sources.len()) {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-bank-configuration-source-count",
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
                tonic::Code::InvalidArgument, "server-bank-repeated-source",
            ));
        }
    }
    Ok(())
}

async fn public_record<const N: usize>(
    pool: &PgPool,
    profile: &str,
    table: &str,
    fields: [(&str, String); N],
) -> Result<HashMap<String, Value>, Status> {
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
    fields: [(&str, String); N],
    names: &ColumnNames,
    aliases: &crate::catalog::shared::option_aliases::OutputAliases,
) -> Result<HashMap<String, Value>, Status> {
    let mut data = fields
        .into_iter()
        .map(|(physical, value)| Ok((names.alias(physical)?.to_string(), value)))
        .collect::<Result<HashMap<_, _>, Status>>()?;
    crate::catalog::shared::option_aliases::expose_output_aliases(&mut data, aliases);
    Ok(data
        .into_iter()
        .map(|(key, value)| (key, Value { kind: Some(Kind::StringValue(value)) }))
        .collect())
}

async fn binding_record(
    pool: &PgPool,
    profile: &str,
    binding: &api::Binding,
) -> Result<HashMap<String, Value>, Status> {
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
    public_record(pool, profile, tables::BINDINGS, [
        ("name", binding.name.clone()),
        ("bank", bank.to_string()),
        ("account_table_id", binding.account_table_id.clone()),
        ("account_row_id", binding.account_row_id.clone()),
        ("iban_column_id", binding.iban_column_id.clone()),
        ("currency_column_id", binding.currency_column_id.clone()),
        ("account_link_column_id", binding.account_link_column_id.clone()),
        ("ledger_start_date", model::date(&binding.ledger_start_date)?.to_string()),
        ("ledger_opening_balance", binding.ledger_opening_balance.clone()),
    ]).await
}

async fn source_record(
    pool: &PgPool,
    profile: &str,
    binding_id: i64,
    source: &api::SourceBinding,
) -> Result<HashMap<String, Value>, Status> {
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
        ("binding_id", binding_id.to_string()),
        ("kind", kind.to_string()),
        ("table_id", source.table_id.clone()),
        ("amount_column_id", source.amount_column_id.clone()),
        ("credit_column_id", source.credit_column_id.clone()),
        ("date_column_id", source.date_column_id.clone()),
        ("reference_column_id", source.reference_column_id.clone()),
        ("counterparty_column_id", source.counterparty_column_id.clone()),
        ("account_column_id", source.account_column_id.clone()),
        ("currency_column_id", source.currency_column_id.clone()),
        ("flow", flow.to_string()),
    ]).await
}

pub(super) async fn save_batch(
    pool: &PgPool,
    indexer: &mpsc::Sender<IndexCommand>,
    profile: &str,
    role: &str,
    actor: Uuid,
    draft: api::Binding,
    affected_profiles: &[String],
) -> Result<api::Binding, Status> {
    validate_batch_sources(&draft)?;
    let preferences = crate::tables_data::grpc::load_user_table_preferences(pool, actor).await?;
    let mut tx = pool.begin().await.map_err(crate::error::internal)?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")
        .execute(&mut *tx).await.map_err(crate::error::internal)?;
    let schema = storage::profile(&mut tx, profile).await?;
    storage::lock(&mut tx, schema).await?;
    let previous = if draft.id.is_empty() {
        if draft.sources.iter().any(|source| !source.id.is_empty()) {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument, "server-bank-new-binding-source-identity",
            ));
        }
        None
    } else {
        let previous = storage::binding(&mut tx, schema, &draft.id).await?;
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
    let options = batch_options();
    let mut cache = LinkDisplayCache::default();
    let mut notifications = Vec::new();
    let data = binding_record(pool, profile, &draft).await?;
    let id = if draft.id.is_empty() {
        let inserted = insert_row_in_transaction_with_options(
            pool, &mut tx, TransactionalInsert {
                profile_name: profile.to_string(),
                table_name: tables::BINDINGS.to_string(),
                row: IncomingRow::Public(data),
                computed: ComputedValues::Supplied,
                actor,
                user_timezone: preferences.timezone.clone(),
                phone_country: Some(preferences.phone_country.clone()),
            }, indexer, &mut cache, Some(options.clone()),
        ).await?;
        inserted.inserted_id
    } else {
        let id = model::id(&draft.id)?;
        update_row_in_transaction(
            pool, &mut tx, PutTableDataRequest {
                profile_name: profile.to_string(),
                table_name: tables::BINDINGS.to_string(),
                id,
                data,
                expected_revision: model::id(&draft.revision)?,
            }, actor, indexer, &preferences.timezone, Some(&preferences.phone_country),
            true, affected_profiles, options.clone(),
        ).await?;
        id
    };
    notifications.push(IndexCommand::AddOrUpdate(IndexCommandData {
        profile_name: profile.to_string(), table_name: tables::BINDINGS.to_string(), row_id: id,
    }));
    if let Some(previous) = &previous {
        for source in previous.sources.iter().filter(|old| {
            !draft.sources.iter().any(|source| source.id == old.id)
        }) {
            let source_id = model::id(&source.id)?;
            delete_row_in_transaction(
                pool, &mut tx, DeleteTableDataRequest {
                    profile_name: profile.to_string(), table_name: tables::SOURCES.to_string(),
                    record_id: source_id, expected_revision: model::id(&source.revision)?,
                }, indexer, actor, options.clone(),
            ).await?;
            notifications.push(IndexCommand::Delete(IndexCommandData {
                profile_name: profile.to_string(), table_name: tables::SOURCES.to_string(),
                row_id: source_id,
            }));
        }
    }
    for source in &draft.sources {
        if previous.as_ref().is_some_and(|binding| {
            binding.sources.iter().any(|saved| saved == source)
        }) {
            continue;
        }
        let data = source_record(pool, profile, id, source).await?;
        let source_id = if source.id.is_empty() {
            insert_row_in_transaction_with_options(
                pool, &mut tx, TransactionalInsert {
                    profile_name: profile.to_string(), table_name: tables::SOURCES.to_string(),
                    row: IncomingRow::Public(data), computed: ComputedValues::Supplied,
                    actor, user_timezone: preferences.timezone.clone(),
                    phone_country: Some(preferences.phone_country.clone()),
                }, indexer, &mut cache, Some(options.clone()),
            ).await?.inserted_id
        } else {
            let source_id = model::id(&source.id)?;
            update_row_in_transaction(
                pool, &mut tx, PutTableDataRequest {
                    profile_name: profile.to_string(), table_name: tables::SOURCES.to_string(),
                    id: source_id, data, expected_revision: model::id(&source.revision)?,
                }, actor, indexer, &preferences.timezone, Some(&preferences.phone_country),
                false, &[], options.clone(),
            ).await?;
            source_id
        };
        notifications.push(IndexCommand::AddOrUpdate(IndexCommandData {
            profile_name: profile.to_string(), table_name: tables::SOURCES.to_string(),
            row_id: source_id,
        }));
    }
    let mut saved = storage::binding(&mut tx, schema, &id.to_string()).await?;
    bindings::validate_account(&mut tx, schema, Some(role), &mut saved).await?;
    for source in &saved.sources {
        bindings::validate_source(&mut tx, schema, Some(role), &saved, source).await?;
    }
    bindings::authorize_tables(&mut tx, schema, role, &saved).await?;
    storage::audit(
        &mut tx, schema, id, None, None, actor, storage::AuditAction::BindingSaved,
        "", &saved.encode_to_vec(),
    ).await?;
    tx.commit().await.map_err(crate::error::internal)?;
    for command in notifications {
        notify_indexer(indexer, command);
    }
    Ok(saved)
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
            [("name", "Business account".into()), ("bank", "other".into())],
            &names,
            &aliases,
        ).unwrap();
        assert_eq!(data["bank"].kind, Some(Kind::StringValue("Business account".into())));
        assert_eq!(data["Bank choice"].kind, Some(Kind::StringValue("My bank".into())));
        let physical = crate::catalog::shared::row_data::PhysicalRow::from_public(
            data, &names, &[],
        ).unwrap();
        assert_eq!(physical["name"].kind, Some(Kind::StringValue("Business account".into())));
        assert!(public_record_data([("unknown", "value".into())], &names, &aliases).is_err());
        assert!(names.insert("BANK", "another_column").is_err());
    }
}
