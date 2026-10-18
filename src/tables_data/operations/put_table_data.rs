// src/tables_data/operations/put_table_data.rs

use crate::catalog::shared::schema_qualifier::quote_identifier;
use crate::table_script::dependencies::DependencyKind;
use common::proto::komp_ac::table_definition::ColumnDefinition;
use common::proto::komp_ac::tables_data::{PutTableDataRequest, PutTableDataResponse};
use sqlx::postgres::PgArguments;
use sqlx::{Arguments, PgPool, Postgres, Row, Transaction};

use super::post_table_data::TransactionScope;
use tonic::Status;
use uuid::Uuid;

use prost_types::value::Kind;
use rust_decimal::Decimal;
use std::collections::HashMap;

use crate::catalog::shared::column_mapping::{
    CompanionColumns, dangling_link_status, load_table_column_mappings,
};
use crate::catalog::shared::system_table::{
    reject_system_table_rows_by_name, validate_user_maintained_system_table_write,
};
use crate::column_types::credit_card::validate_credit_card_values;
use crate::column_types::email_address::validate_email_address_values;
use crate::column_types::gtin::validate_gtin_values;
use crate::column_types::iban::enrich_iban_values;
use crate::column_types::money::{
    format_decimal, money_from_decimal, parse_decimal_exact, round_money, validate_money_input,
};
use crate::column_types::phone_number::enrich_phone_values;
use crate::column_types::temporal::{
    InstantText, TemporalType, add_null_for_sqlx, is_temporal_sql_type, parse_for_sqlx,
    read_temporal_text,
};
use crate::search::{
    IndexCommand, IndexCommandData, SearchIndexOperation, enqueue_search_index_job, notify_indexer,
};
use crate::steel::execution;
use crate::table_definition::models::{is_ledger_backed, map_field_type};
use crate::table_validation::runtime::{load_runtime_validations, validate_put_input};
use tokio::sync::mpsc;
use tracing::{error, warn};

use super::computed_value::{ComparedValueSource, ComputedValues, request_value, values_match};
use super::integer_value::{bigint_column, integer_column};
use super::{
    TRANSACTION_MAX_ATTEMPTS, is_retryable_transaction_failure, wait_before_transaction_retry,
};
use super::{computed_value_mismatch_status, row_stale_status};

#[derive(sqlx::FromRow)]
struct ScriptValidationRecord {
    id: i64,
    target_column: String,
    script: String,
}

/// Updates table data with validation through associated scripts.
///
/// This function handles updating records in dynamically defined tables while:
/// - Validating permissions and column existence
/// - Executing validation scripts for computed columns
/// - Performing type-safe database updates
/// - Maintaining search index consistency
pub async fn put_table_data(
    db_pool: &PgPool,
    request: PutTableDataRequest,
    indexer_tx: &mpsc::Sender<IndexCommand>,
) -> Result<PutTableDataResponse, Status> {
    put_table_data_for_timezone(db_pool, request, indexer_tx, "UTC", None).await
}

pub async fn put_table_data_for_timezone(
    db_pool: &PgPool,
    request: PutTableDataRequest,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    user_timezone: &str,
    phone_country: Option<&str>,
) -> Result<PutTableDataResponse, Status> {
    put_table_data_with_confirmation_for_timezone(
        db_pool,
        request,
        indexer_tx,
        user_timezone,
        phone_country,
        false,
        Vec::new(),
        None,
        None,
    )
    .await
}

pub async fn put_table_data_for_actor_timezone(
    db_pool: &PgPool,
    request: PutTableDataRequest,
    actor_id: Uuid,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    user_timezone: &str,
    phone_country: Option<&str>,
) -> Result<PutTableDataResponse, Status> {
    put_table_data_with_confirmation_for_timezone(
        db_pool,
        request,
        indexer_tx,
        user_timezone,
        phone_country,
        false,
        Vec::new(),
        None,
        Some(actor_id),
    )
    .await
}

pub async fn put_table_data_confirmed_for_timezone(
    db_pool: &PgPool,
    request: PutTableDataRequest,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    user_timezone: &str,
    phone_country: Option<&str>,
    expected_affected_profiles: Vec<String>,
) -> Result<PutTableDataResponse, Status> {
    put_table_data_with_confirmation_for_timezone(
        db_pool,
        request,
        indexer_tx,
        user_timezone,
        phone_country,
        true,
        expected_affected_profiles,
        None,
        None,
    )
    .await
}

pub async fn put_table_data_confirmed_for_actor_timezone(
    db_pool: &PgPool,
    request: PutTableDataRequest,
    actor_id: Uuid,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    user_timezone: &str,
    phone_country: Option<&str>,
    expected_affected_profiles: Vec<String>,
) -> Result<PutTableDataResponse, Status> {
    put_table_data_with_confirmation_for_timezone(
        db_pool,
        request,
        indexer_tx,
        user_timezone,
        phone_country,
        true,
        expected_affected_profiles,
        None,
        Some(actor_id),
    )
    .await
}

pub(crate) async fn put_table_data_with_confirmation_for_timezone(
    db_pool: &PgPool,
    request: PutTableDataRequest,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    user_timezone: &str,
    phone_country: Option<&str>,
    confirmed: bool,
    expected_affected_profiles: Vec<String>,
    capability_options: Option<crate::capabilities::RowOptions>,
    selected_by_user_id: Option<Uuid>,
) -> Result<PutTableDataResponse, Status> {
    put_table_data_retrying(
        db_pool,
        request,
        indexer_tx,
        user_timezone,
        phone_country,
        confirmed,
        expected_affected_profiles,
        capability_options,
        selected_by_user_id,
        ComputedValues::Supplied,
    )
    .await
}

/// An update by a server-side writer. Script-computed columns it leaves out
/// are stored as the scripts compute them; see [`ComputedValues`].
pub(crate) async fn put_table_data_server_computed(
    db_pool: &PgPool,
    request: PutTableDataRequest,
    actor_id: Uuid,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    confirmed: bool,
    expected_affected_profiles: Vec<String>,
) -> Result<PutTableDataResponse, Status> {
    put_table_data_retrying(
        db_pool,
        request,
        indexer_tx,
        "UTC",
        None,
        confirmed,
        expected_affected_profiles,
        None,
        Some(actor_id),
        ComputedValues::Server,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn put_table_data_retrying(
    db_pool: &PgPool,
    request: PutTableDataRequest,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    user_timezone: &str,
    phone_country: Option<&str>,
    confirmed: bool,
    expected_affected_profiles: Vec<String>,
    capability_options: Option<crate::capabilities::RowOptions>,
    selected_by_user_id: Option<Uuid>,
    computed: ComputedValues,
) -> Result<PutTableDataResponse, Status> {
    for attempt in 1..=TRANSACTION_MAX_ATTEMPTS {
        let result = put_table_data_attempt(
            db_pool,
            request.clone(),
            indexer_tx,
            user_timezone,
            phone_country,
            confirmed,
            &expected_affected_profiles,
            capability_options.clone(),
            selected_by_user_id,
            computed,
        )
        .await;
        match result {
            Err(status)
                if attempt < TRANSACTION_MAX_ATTEMPTS
                    && is_retryable_transaction_failure(&status) =>
            {
                warn!(attempt, "Retrying table-data update transaction");
                wait_before_transaction_retry(attempt).await;
            }
            result => return result,
        }
    }
    Err(crate::error::internal(
        "Serializable update retry loop exhausted",
    ))
}

/// Updates inside a `RowBatch` transaction. The batch sets the isolation
/// level, runs `rows_written` for the options, commits and notifies the indexer.
pub(super) async fn update_row_in_transaction(
    db_pool: &PgPool,
    transaction: &mut Transaction<'_, Postgres>,
    request: PutTableDataRequest,
    actor: Uuid,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    user_timezone: &str,
    phone_country: Option<&str>,
    confirmed: bool,
    affected_profiles: &[String],
    options: crate::capabilities::RowOptions,
) -> Result<PutTableDataResponse, Status> {
    put_table_data_attempt_with_transaction(
        db_pool, request, indexer_tx, user_timezone, phone_country,
        confirmed, affected_profiles, Some(options), Some(actor),
        ComputedValues::Supplied, Some(transaction),
    )
    .await
}

async fn put_table_data_attempt(
    db_pool: &PgPool,
    request: PutTableDataRequest,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    user_timezone: &str,
    phone_country: Option<&str>,
    confirmed: bool,
    expected_affected_profiles: &[String],
    capability_options: Option<crate::capabilities::RowOptions>,
    selected_by_user_id: Option<Uuid>,
    computed: ComputedValues,
) -> Result<PutTableDataResponse, Status> {
    put_table_data_attempt_with_transaction(
        db_pool, request, indexer_tx, user_timezone, phone_country,
        confirmed, expected_affected_profiles, capability_options,
        selected_by_user_id, computed, None,
    )
    .await
}

async fn put_table_data_attempt_with_transaction(
    db_pool: &PgPool,
    mut request: PutTableDataRequest,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    user_timezone: &str,
    phone_country: Option<&str>,
    confirmed: bool,
    expected_affected_profiles: &[String],
    capability_options: Option<crate::capabilities::RowOptions>,
    selected_by_user_id: Option<Uuid>,
    computed: ComputedValues,
    external_transaction: Option<&mut Transaction<'_, Postgres>>,
) -> Result<PutTableDataResponse, Status> {
    let profile_name = request.profile_name;
    let table_name = request.table_name;
    let record_id = request.id;
    let expected_revision = request.expected_revision;
    if expected_revision < 1 {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-a5be743ab7ed",
        ));
    }

    // Fetch schema and table metadata
    crate::catalog::shared::table_resolution::require_data_scope(db_pool, &profile_name).await?;
    let resolved = crate::catalog::shared::table_resolution::resolve_visible_table(
        db_pool,
        &profile_name,
        &table_name,
    )
    .await?;
    let schema_id = resolved.schema_id;
    let storage_schema_name = resolved.schema_name.clone();
    let table_name = resolved.table_name.clone();

    reject_system_table_rows_by_name(db_pool, schema_id, &table_name).await?;

    let table_def = sqlx::query!(
        "SELECT id, columns FROM table_definitions WHERE id = $1",
        resolved.table_definition_id
    )
    .fetch_optional(db_pool)
    .await
    .map_err(|e| crate::error::internal(format!("Table lookup error: {}", e)))?
    .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-b654319287ec"))?;

    let stored_columns: Vec<ColumnDefinition> =
        serde_json::from_value(table_def.columns.clone())
            .map_err(|e| crate::error::internal(format!("Column parsing error: {}", e)))?;
    let column_mappings = load_table_column_mappings(db_pool, table_def.id, &stored_columns)
        .await
        .map_err(|e| crate::error::internal(format!("Column mapping lookup error: {}", e)))?;
    let value_bindings = crate::capabilities::registry()
        .load_value_bindings(db_pool, table_def.id)
        .await?;
    let mut column_names =
        crate::catalog::shared::row_data::ColumnNames::from_mappings(&column_mappings)?;
    value_bindings.add_input_names(&mut column_names)?;
    let mut data = crate::catalog::shared::row_data::PhysicalRow::from_public(
        std::mem::take(&mut request.data),
        &column_names,
        &["deleted"],
    )?;
    validate_user_maintained_system_table_write(
        &table_name,
        data.keys().map(String::as_str),
        false,
    )?;
    let stored_columns = crate::catalog::shared::row_data::physical_column_definitions(
        &stored_columns,
        &column_mappings,
    )?;
    let accepted_link_versions =
        super::link_projections::extract_accepted_versions(&mut data, &stored_columns)?;

    if let Some(column) = stored_columns
        .iter()
        .find(|column| is_ledger_backed(column) && data.contains_key(&column.name))
    {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-698d671d164a",
            &[("v0", format!("{}", column_names.alias(&column.name)?))],
        ));
    }

    let mut columns = Vec::new();
    let mut logical_types = HashMap::new();
    for col_def in &stored_columns {
        let col_name = col_def.name.clone();
        let sql_type = map_field_type(&col_def.field_type).map_err(|e| {
            crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-d6c075c2ad9e",
                &[
                    ("v0", format!("{}", col_name)),
                    ("detail1", format!("{}", e)),
                ],
            )
        })?;
        logical_types.insert(col_name.clone(), col_def.field_type.clone());
        columns.push((col_name, sql_type));
    }
    let column_types: HashMap<String, String> = columns.iter().cloned().collect();
    let mut raw_temporal_updates: Vec<(String, Option<String>, Option<String>)> = Vec::new();
    // Which column is a phone's country, or an IBAN's BBAN, is what the table
    // recorded when the columns were created -- so a renamed companion, or a
    // renamed parent, is still found.
    let companions = CompanionColumns::from_mappings(&column_mappings);
    super::link_projections::reject_user_writes(db_pool, table_def.id, &data).await?;
    enrich_phone_values(&mut data, &logical_types, &companions, phone_country, false)?;
    enrich_iban_values(&mut data, &logical_types, &companions)?;
    validate_credit_card_values(&mut data, &logical_types)?;
    validate_email_address_values(&mut data, &logical_types)?;
    validate_gtin_values(&mut data, &logical_types)?;
    crate::catalog::shared::option_aliases::resolve_option_alias_inputs(
        db_pool,
        table_def.id,
        &mut data,
    )
    .await?;
    validate_money_input(&data, &column_mappings)?;

    // A link is a user column, named by its alias like any other, so the only
    // system columns a request may name are these.
    let system_columns = ["deleted".to_string()];
    let source = crate::catalog::shared::table_source::load(db_pool, table_def.id).await?;
    source.validate_input(&data, &column_names)?;
    let qualified_table = source.read_sql();
    let physical_table = source.physical_relation();
    let capability_values = capability_options.as_ref().map(|options| options.values());
    let capability_table = crate::capabilities::TableContext {
        schema_id,
        profile_name: &profile_name,
        table_definition_id: table_def.id,
        table_name: &table_name,
        qualified_table: &qualified_table,
    };
    crate::capabilities::registry()
        .row_input(
            db_pool,
            &mut crate::capabilities::RowInput {
                reference_match: common::proto::komp_ac::tables_data::ImportReferenceMatch::Key,
                table: capability_table,
                mutation: crate::capabilities::RowMutation::Update,
                columns: &stored_columns,
                names: &column_names,
                data: &mut data,
                options: capability_values,
            },
        )
        .await?;

    let system_columns_set: std::collections::HashSet<_> =
        system_columns.iter().map(|s| s.as_str()).collect();
    let user_columns: Vec<&String> = columns.iter().map(|(name, _)| name).collect();

    for key in data.keys() {
        if !system_columns_set.contains(key.as_str()) && !user_columns.contains(&&key.to_string()) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-9d4241e07afd",
                &[("v0", format!("{}", key))],
            ));
        }
    }
    let validations = load_runtime_validations(db_pool, table_def.id).await?;
    validate_put_input(&validations, &column_types, &data)?;

    let owns_transaction = external_transaction.is_none();
    let mut transaction = match external_transaction {
        Some(transaction) => TransactionScope::Borrowed(transaction),
        None => TransactionScope::Owned(db_pool.begin().await.map_err(|error| {
            crate::error::internal(format!("Failed to start data transaction: {}", error))
        })?),
    };
    let mut tx = transaction.as_mut();
    if owns_transaction {
        sqlx::query("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")
            .execute(&mut **tx)
            .await
            .map_err(|error| {
                crate::error::internal(format!("Failed to isolate data transaction: {}", error))
            })?;
    }
    let scripts = sqlx::query_as::<_, ScriptValidationRecord>(
        r#"SELECT script.id, target_column.physical_name AS target_column, script.script
           FROM table_scripts script
           JOIN table_definition_columns target_column
             ON target_column.table_definition_id = script.table_definitions_id
            AND target_column.physical_name = script.target_column
           WHERE script.table_definitions_id = $1"#,
    )
    .bind(table_def.id)
    .fetch_all(&mut **tx)
    .await
    .map_err(|e| crate::error::internal(format!("Failed to fetch scripts: {}", e)))?;

    let mut required_columns = std::collections::HashSet::new();

    required_columns.insert("id".to_string());
    required_columns.insert("deleted".to_string());
    required_columns.insert("row_revision".to_string());
    for script_record in &scripts {
        required_columns.insert(script_record.target_column.clone());
    }
    for key in data.keys() {
        required_columns.insert(key.clone());
        if logical_types
            .get(key)
            .is_some_and(|field_type| field_type.eq_ignore_ascii_case("phone_extension"))
        {
            let phone_name = companions.parent_of(key).ok_or_else(|| {
                crate::error::internal(format!(
                    "Phone extension '{key}' has no recorded parent column"
                ))
            })?;
            required_columns.insert(phone_name.to_string());
        }
    }

    if !scripts.is_empty() {
        let script_ids: Vec<i64> = scripts.iter().map(|s| s.id).collect();

        let dependencies = sqlx::query!(
            r#"SELECT sd.target_table_id, sd.dependency_type AS "dependency_type!", sd.context_info,
                      td.table_name AS "target_table!",
                      link_column.physical_name AS "link_column?",
                      column_meta.physical_name AS "physical_column?"
               FROM script_dependencies sd
               JOIN table_definitions td ON sd.target_table_id = td.id
               LEFT JOIN table_definition_columns link_column
                 ON link_column.id = sd.link_column_id
               LEFT JOIN table_definition_columns column_meta
                 ON column_meta.table_definition_id = td.id
                AND column_meta.physical_name = sd.context_info->>'column'
               WHERE sd.script_id = ANY($1)"#,
            &script_ids
        )
        .fetch_all(&mut **tx)
        .await
        .map_err(|e| {
            crate::error::internal(format!("Failed to fetch script dependencies: {}", e))
        })?;

        for dep in dependencies {
            let dependency_kind: DependencyKind = dep.dependency_type.parse().map_err(|error| {
                crate::error::internal(format!("Invalid script dependency kind: {error}"))
            })?;
            if dependency_kind == DependencyKind::RelatedAggregate {
                continue;
            }
            if dep.target_table == table_name {
                // Script references this table - add specific columns it uses
                match dependency_kind {
                    DependencyKind::ColumnAccess => {
                        if let Some(column) = dep.physical_column {
                            required_columns.insert(column);
                        }
                    }
                    _ => {}
                }
            } else if let Some(link_column) = dep.link_column {
                // The script reaches another table through a link resolved at
                // save time; that link's column carries the row id it needs.
                required_columns.insert(link_column);
            }
        }
    }

    let columns_clause = required_columns
        .iter()
        .map(|name| {
            if let Some(sql_type) = column_types.get(name) {
                let physical_name = name;
                let is_temporal = logical_types
                    .get(name)
                    .and_then(|field_type| TemporalType::parse(field_type).ok())
                    .is_some();
                if sql_type.starts_with("NUMERIC") || is_temporal {
                    format!(
                        "{} AS {}",
                        quote_identifier(physical_name),
                        quote_identifier(name)
                    )
                } else {
                    format!(
                        "COALESCE({}::TEXT, '') AS {}",
                        quote_identifier(physical_name),
                        quote_identifier(name)
                    )
                }
            } else {
                let quoted = quote_identifier(name);
                format!("COALESCE({quoted}::TEXT, '') AS {quoted}")
            }
        })
        .collect::<Vec<_>>()
        .join(", ");

    let select_sql = format!(
        "SELECT {}, version AS __row_version FROM {} current_source WHERE id = $1 FOR UPDATE",
        columns_clause, qualified_table
    );

    let current_row = sqlx::query(sqlx::AssertSqlSafe(select_sql))
        .bind(record_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(|e| crate::error::internal(format!("Failed to fetch current row state: {}", e)))?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-60de363f3674"))?;

    if !data.is_empty() || capability_options.is_some() {
        let row_version: i64 = current_row.try_get("__row_version").map_err(|e| {
            crate::error::internal(format!("Failed to read current row version: {}", e))
        })?;
        super::row_versioning::require_archive_for_linked_values(
            &mut tx,
            &resolved,
            record_id,
            row_version,
        )
        .await?;
        let affected = super::row_versioning::affected_profiles_for_put(
            &mut tx,
            &resolved,
            record_id,
            row_version,
        )
        .await?;
        let mut expected = expected_affected_profiles.to_vec();
        expected.sort();
        expected.dedup();
        if !affected.is_empty() && (!confirmed || affected != expected) {
            return Err(super::versioned_update_confirmation_status(
                crate::i18n::text_args(
                    "server-detail-81237c035382",
                    &[("v0", format!("{}", affected.join(", ")))],
                ),
                &affected,
            ));
        }
    }

    let mut current_row_data =
        crate::catalog::shared::row_data::PhysicalRow::from_storage(HashMap::new());
    for col_name in &required_columns {
        let value = if logical_types
            .get(col_name)
            .is_some_and(|field_type| field_type.eq_ignore_ascii_case("money"))
        {
            let currency = column_mappings
                .iter()
                .find(|mapping| mapping.physical_name == *col_name)
                .and_then(|mapping| mapping.currency.as_deref())
                .ok_or_else(|| {
                    crate::error::internal(format!(
                        "MONEY column '{}' is missing its currency",
                        col_name
                    ))
                })?;
            crate::column_types::stored_decimal::read_optional(&current_row, col_name.as_str())
                .map_err(|e| {
                    crate::error::internal(format!(
                        "Failed to read current money value for '{}': {}",
                        col_name, e
                    ))
                })?
                .map(|amount| {
                    money_from_decimal(amount, currency)
                        .map(|money| format_decimal(money.amount()))
                        .map_err(crate::error::internal)
                })
                .transpose()?
                .unwrap_or_default()
        } else if let Some(temporal_type) = logical_types
            .get(col_name)
            .and_then(|field_type| TemporalType::parse(field_type).ok())
        {
            read_temporal_text(
                &current_row,
                col_name,
                temporal_type,
                InstantText::Canonical,
            )?
        } else if column_types
            .get(col_name)
            .is_some_and(|sql_type| sql_type.starts_with("NUMERIC"))
        {
            crate::column_types::stored_decimal::read_optional(&current_row, col_name.as_str())
                .map_err(|e| {
                    crate::error::internal(format!(
                        "Failed to read current decimal value for '{}': {}",
                        col_name, e
                    ))
                })?
                .map(|amount| format_decimal(&amount))
                .unwrap_or_default()
        } else {
            current_row.try_get(col_name.as_str()).map_err(|e| {
                crate::error::internal(format!(
                    "Failed to read current value for '{}': {}",
                    col_name, e
                ))
            })?
        };
        current_row_data.insert(col_name.clone(), value);
    }
    let capability_state = crate::capabilities::registry()
        .prepare_write(
            &mut tx,
            &mut crate::capabilities::RowInput {
                reference_match: common::proto::komp_ac::tables_data::ImportReferenceMatch::Key,
                table: capability_table,
                mutation: crate::capabilities::RowMutation::Update,
                columns: &stored_columns,
                names: &column_names,
                data: &mut data,
                options: capability_values,
            },
        )
        .await?;
    let link_writes = super::link_projections::resolve_writes_with_versions(
        &mut tx,
        table_def.id,
        &data,
        Some(&current_row_data),
        &accepted_link_versions,
    )
    .await?;
    let link_version_writes = link_writes.versions;
    let projection_writes = link_writes.projections;
    validate_put_input(
        &validations,
        &column_types,
        &super::link_projections::validation_values(&projection_writes),
    )?;

    let current_revision = current_row_data
        .get("row_revision")
        .and_then(|revision| revision.parse::<i64>().ok())
        .ok_or_else(|| crate::error::internal("Stored row revision is invalid"))?;
    if current_row_data
        .get("deleted")
        .is_some_and(|deleted| deleted == "true")
    {
        return Err(row_stale_status(crate::i18n::text_args(
            "server-detail-fcc3736dc10b",
            &[("v0", format!("{}", record_id))],
        )));
    }
    if current_revision != expected_revision {
        return Err(row_stale_status(crate::i18n::text_args(
            "server-detail-f1dcff514235",
            &[
                ("v0", format!("{}", record_id)),
                ("v1", format!("{}", expected_revision)),
                ("v2", format!("{}", current_revision)),
            ],
        )));
    }

    // Extract update data from request without modifying user input
    let mut update_data = HashMap::new();
    for (key, proto_value) in data.iter() {
        let str_val = match &proto_value.kind {
            Some(Kind::StringValue(s)) => s.to_string(),
            Some(Kind::NumberValue(n)) => n.to_string(),
            Some(Kind::BoolValue(b)) => b.to_string(),
            Some(Kind::NullValue(_)) | None => String::new(),
            _ => {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-4102ca1ca43e",
                    &[("v0", format!("{}", key))],
                ));
            }
        };
        update_data.insert(key.clone(), str_val);
    }

    // Create final context by merging current data with updates
    let mut final_context_data = current_row_data.clone();
    final_context_data.extend(update_data.clone());
    for projection in &projection_writes {
        final_context_data.insert(
            projection.output_physical_name.clone(),
            projection.value.clone().unwrap_or_default(),
        );
    }
    for (phone_name, field_type) in &logical_types {
        if !field_type.eq_ignore_ascii_case("phone") {
            continue;
        }
        let extension_name = companions
            .of(
                phone_name,
                crate::table_definition::models::companion_role::EXTENSION,
            )
            .ok_or_else(|| {
                crate::error::internal(format!(
                    "Phone column '{phone_name}' has no recorded extension column"
                ))
            })?;
        if final_context_data
            .get(extension_name)
            .is_some_and(|extension| !extension.is_empty())
            && !final_context_data
                .get(phone_name)
                .is_some_and(|phone| !phone.is_empty())
        {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-cf6efe7d3c88",
                &[
                    ("v0", format!("{}", extension_name)),
                    ("v1", format!("{}", phone_name)),
                ],
            ));
        }
    }

    // Execute and validate scripts for computed columns
    let mut ledger_effects_by_script = Vec::new();
    for script_record in scripts {
        let script_id = script_record.id;
        let target_column = script_record.target_column;
        let target_label = column_names.alias(&target_column)?;

        let target_sql_type = columns
            .iter()
            .find(|(name, _)| name == &target_column)
            .map(|(_, sql_type)| sql_type.as_str())
            .ok_or_else(|| {
                crate::error::internal(format!(
                    "Script target column '{}' has no SQL type",
                    target_column
                ))
            })?;
        let target_mapping = column_mappings
            .iter()
            .find(|mapping| mapping.physical_name == target_column)
            .ok_or_else(|| {
                crate::error::internal(format!(
                    "Script target column '{}' has no column mapping",
                    target_column
                ))
            })?;

        // Execute script with current context
        let script_context = crate::steel::snapshot::prepare_script_context(
            &mut tx,
            script_record.id,
            &storage_schema_name,
            &table_name,
            Some(record_id),
            &final_context_data,
            &HashMap::new(),
            &HashMap::new(),
        )
        .await?;
        let script_result = execution::execute_script_with_reused_engine(
            script_record.script.clone(),
            "STRINGS",
            script_context,
        )
        .await
        .map_err(|e| {
            error!("Script execution failed for '{}': {:?}", target_column, e);
            crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-bd3109af328e",
                &[
                    ("v0", format!("{}", target_label)),
                    ("detail1", format!("{}", e)),
                ],
            )
        })?;

        let (mut script_output_vec, effects) = script_result.into_strings_and_ledger_effects();
        ledger_effects_by_script.push((script_id, effects));

        let script_output = script_output_vec
            .pop()
            .ok_or_else(|| crate::error::internal("Script returned no values"))?;

        if update_data.contains_key(&target_column) {
            // Case A: Column is being updated - validate user input against script output
            let user_value = update_data.get(&target_column).ok_or_else(|| {
                crate::error::internal(format!(
                    "Internal error: Column '{}' missing from update data",
                    target_column
                ))
            })?;

            if !values_match(
                user_value,
                &script_output,
                target_sql_type,
                target_mapping,
                ComparedValueSource::Request,
            )? {
                return Err(computed_value_mismatch_status(crate::i18n::text_args(
                    "server-detail-03b9bf6b9b80",
                    &[
                        ("v0", format!("{}", target_label)),
                        ("v1", format!("{}", script_output)),
                        ("v2", format!("{}", user_value)),
                    ],
                )));
            }
        } else {
            let current_value = current_row_data
                .get(&target_column)
                .cloned()
                .ok_or_else(|| {
                    crate::error::internal(format!(
                        "Current value for '{}' is missing from fetched row data",
                        target_column
                    ))
                })?;

            if !values_match(
                &current_value,
                &script_output,
                target_sql_type,
                target_mapping,
                ComparedValueSource::StoredRow,
            )? {
                // The server computes for this writer: store the new result.
                if computed == ComputedValues::Server {
                    data.insert(
                        target_column.clone(),
                        request_value(target_sql_type, &script_output)?,
                    );
                    final_context_data.insert(target_column.clone(), script_output.clone());
                    continue;
                }
                return Err(computed_value_mismatch_status(crate::i18n::text_args(
                    "server-detail-75555d3e4e5c",
                    &[
                        ("v0", format!("{}", target_label)),
                        ("v1", format!("{}", current_value)),
                        ("v2", format!("{}", script_output)),
                        ("v3", format!("{}", target_label)),
                    ],
                )));
            }
        }
    }

    crate::capabilities::registry()
        .row(
            &mut tx,
            crate::capabilities::RowPhase::BeforeWrite,
            &crate::capabilities::RowContext {
                table: capability_table,
                mutation: crate::capabilities::RowMutation::Update,
                record_id: Some(record_id),
                revision: current_revision,
                actor_id: selected_by_user_id,
                previous: Some(&current_row_data),
                changes: Some(&data),
                options: capability_values,
            },
        )
        .await?;

    // Build parameterized UPDATE query with type-safe parameter binding
    let mut params = PgArguments::default();
    let mut set_clauses = Vec::new();
    let mut param_idx = 1;

    for (col, proto_value) in data.into_inner() {
        let column_label = if system_columns_set.contains(col.as_str()) {
            col.as_str()
        } else {
            column_names.alias(&col)?
        };
        let sql_column_name = col.as_str();

        // Determine SQL type for proper parameter binding
        let sql_type = if system_columns_set.contains(col.as_str()) {
            match col.as_str() {
                "deleted" => "BOOLEAN",
                _ if col.ends_with("_id") => "BIGINT",
                _ => {
                    return Err(crate::i18n::status(
                        tonic::Code::InvalidArgument,
                        "server-98ef13664fef",
                    ));
                }
            }
        } else {
            columns
                .iter()
                .find(|(name, _)| name == &col)
                .map(|(_, sql_type)| sql_type.as_str())
                .ok_or_else(|| {
                    crate::i18n::status_args(
                        tonic::Code::InvalidArgument,
                        "server-template-b201b9e8514a",
                        &[("v0", format!("{}", column_label))],
                    )
                })?
        };

        // Handle NULL values first
        let kind = match &proto_value.kind {
            None | Some(Kind::NullValue(_)) => {
                match sql_type {
                    "BOOLEAN" => params.add(None::<bool>),
                    "TEXT" => params.add(None::<String>),
                    sql_type if is_temporal_sql_type(sql_type) => {
                        let field_type = logical_types.get(&col).ok_or_else(|| {
                            crate::i18n::status_args(
                                tonic::Code::InvalidArgument,
                                "server-template-100b68a9a64d",
                                &[("v0", format!("{}", column_label))],
                            )
                        })?;
                        add_null_for_sqlx(&mut params, TemporalType::parse(field_type)?)
                    }
                    "BIGINT" => params.add(None::<i64>),
                    "INTEGER" => params.add(None::<i32>),
                    s if s.starts_with("NUMERIC") => params.add(None::<Decimal>),
                    _ => {
                        return Err(crate::i18n::status_args(
                            tonic::Code::InvalidArgument,
                            "server-template-078d0afee401",
                            &[("v0", format!("{}", sql_type))],
                        ));
                    }
                }
                .map_err(|e| {
                    crate::error::internal(format!(
                        "Failed to add null parameter for {}: {}",
                        column_label, e
                    ))
                })?;

                set_clauses.push(format!(
                    "\"{}\" = {}",
                    sql_column_name,
                    source.write_parameter(sql_column_name, param_idx)
                ));
                if is_temporal_sql_type(sql_type) {
                    raw_temporal_updates.push((sql_column_name.to_string(), None, None));
                }
                param_idx += 1;
                continue;
            }
            Some(k) => k,
        };

        // Handle typed values with validation
        match sql_type {
            "TEXT" => {
                if let Kind::StringValue(value) = kind {
                    params.add(value).map_err(|e| {
                        crate::i18n::status_args(
                            tonic::Code::InvalidArgument,
                            "server-template-e7dc347333a7",
                            &[
                                ("v0", format!("{}", column_label)),
                                ("detail1", format!("{}", e)),
                            ],
                        )
                    })?;
                } else {
                    return Err(crate::i18n::status_args(
                        tonic::Code::InvalidArgument,
                        "server-template-15b62340c99d",
                        &[("v0", format!("{}", column_label))],
                    ));
                }
            }
            "BOOLEAN" => {
                if let Kind::BoolValue(val) = kind {
                    params.add(val).map_err(|e| {
                        crate::i18n::status_args(
                            tonic::Code::InvalidArgument,
                            "server-template-f59ff4f7d77e",
                            &[
                                ("v0", format!("{}", column_label)),
                                ("detail1", format!("{}", e)),
                            ],
                        )
                    })?;
                } else {
                    return Err(crate::i18n::status_args(
                        tonic::Code::InvalidArgument,
                        "server-template-82f2aa72fb14",
                        &[("v0", format!("{}", column_label))],
                    ));
                }
            }
            sql_type if is_temporal_sql_type(sql_type) => {
                if let Kind::StringValue(value) = kind {
                    let field_type = logical_types.get(&col).ok_or_else(|| {
                        crate::i18n::status_args(
                            tonic::Code::InvalidArgument,
                            "server-template-100b68a9a64d",
                            &[("v0", format!("{}", column_label))],
                        )
                    })?;
                    let temporal_type = TemporalType::parse(field_type)?;
                    let normalized =
                        parse_for_sqlx(value, temporal_type, user_timezone).map_err(|error| {
                            crate::i18n::status_args(
                                tonic::Code::InvalidArgument,
                                "server-template-7e0b1cb26022",
                                &[
                                    ("v0", format!("{}", column_label)),
                                    ("v1", format!("{}", error.message())),
                                ],
                            )
                        })?;
                    raw_temporal_updates.push((
                        sql_column_name.to_string(),
                        Some(value.clone()),
                        temporal_type.kind().source_timezone(user_timezone),
                    ));
                    normalized.add_to(&mut params).map_err(|e| {
                        crate::i18n::status_args(
                            tonic::Code::InvalidArgument,
                            "server-template-e42e7f0c40a4",
                            &[
                                ("v0", format!("{}", column_label)),
                                ("detail1", format!("{}", e)),
                            ],
                        )
                    })?;
                } else {
                    return Err(crate::i18n::status_args(
                        tonic::Code::InvalidArgument,
                        "server-template-54dcb9b2c32c",
                        &[("v0", format!("{}", column_label))],
                    ));
                }
            }
            "BIGINT" => {
                let value = bigint_column(kind, column_label)?;
                params.add(value).map_err(|e| {
                    crate::i18n::status_args(
                        tonic::Code::InvalidArgument,
                        "server-template-9b840886c332",
                        &[
                            ("v0", format!("{}", column_label)),
                            ("detail1", format!("{}", e)),
                        ],
                    )
                })?;
            }
            "INTEGER" => {
                let value = integer_column(kind, column_label)?;
                params.add(value).map_err(|e| {
                    crate::i18n::status_args(
                        tonic::Code::InvalidArgument,
                        "server-template-3a9967ba1d0b",
                        &[
                            ("v0", format!("{}", column_label)),
                            ("detail1", format!("{}", e)),
                        ],
                    )
                })?;
            }
            s if s.starts_with("NUMERIC") => {
                let decimal_val = match kind {
                    Kind::StringValue(s) => parse_decimal_exact(s).map_err(|_| {
                        crate::i18n::status_args(
                            tonic::Code::InvalidArgument,
                            "server-template-3e28119d088b",
                            &[
                                ("v0", format!("{}", column_label)),
                                ("v1", format!("{}", s)),
                            ],
                        )
                    })?,
                    _ => {
                        return Err(crate::i18n::status_args(
                            tonic::Code::InvalidArgument,
                            "server-template-696d4792dd1f",
                            &[("v0", format!("{}", column_label))],
                        ));
                    }
                };
                let decimal_val = if let Some(mapping) = column_mappings
                    .iter()
                    .find(|mapping| mapping.physical_name == col)
                    .filter(|mapping| mapping.field_type.eq_ignore_ascii_case("money"))
                {
                    let currency = mapping.currency.as_deref().ok_or_else(|| {
                        crate::error::internal(format!(
                            "MONEY column '{}' is missing its currency",
                            column_label
                        ))
                    })?;
                    *round_money(
                        money_from_decimal(decimal_val, currency)
                            .map_err(crate::error::internal)?,
                        mapping.rounding,
                    )
                    .amount()
                } else {
                    decimal_val
                };
                params.add(Some(decimal_val)).map_err(|e| {
                    crate::i18n::status_args(
                        tonic::Code::InvalidArgument,
                        "server-template-6aab73b12ffc",
                        &[
                            ("v0", format!("{}", column_label)),
                            ("detail1", format!("{}", e)),
                        ],
                    )
                })?;
            }
            _ => {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-9bd0576e2baf",
                    &[("v0", format!("{}", sql_type))],
                ));
            }
        }

        set_clauses.push(format!(
            "\"{}\" = {}",
            sql_column_name,
            source.write_parameter(sql_column_name, param_idx)
        ));
        param_idx += 1;
    }

    for projection in projection_writes {
        projection.add_to(&mut params)?;
        set_clauses.push(format!(
            "{} = {}",
            super::link_projections::quote(&projection.output_physical_name),
            source.projection_parameter(
                &projection.output_physical_name,
                param_idx,
                &projection.sql_type
            ),
        ));
        param_idx += 1;
    }

    for (version_column, version) in link_version_writes {
        params.add(version).map_err(|e| {
            crate::error::internal(format!("Failed to add link version parameter: {}", e))
        })?;
        set_clauses.push(format!("\"{}\" = ${}", version_column, param_idx));
        param_idx += 1;
    }

    // A rate-only correction must still create a new source-row revision so
    // the replacement posting and its evidence identify a distinct fact.
    if set_clauses.is_empty() && capability_options.is_some() {
        set_clauses.push("\"row_revision\" = \"row_revision\"".to_string());
    }

    if set_clauses.is_empty() {
        return Ok(PutTableDataResponse {
            success: true,
            message: crate::i18n::text("server-final-e5b951565823").into(),
            updated_id: record_id,
            row_revision: current_revision,
            module_records: Vec::new(),
        });
    }

    // Execute the UPDATE query
    let set_clause = set_clauses.join(", ");
    let sql = format!(
        "UPDATE {} SET {} WHERE id = ${} AND ({}) RETURNING id",
        physical_table,
        set_clause,
        param_idx,
        source.scope_predicate()
    );

    params
        .add(record_id)
        .map_err(|e| crate::error::internal(format!("Failed to add record_id parameter: {}", e)))?;

    let result = sqlx::query_scalar_with::<_, i64, _>(sqlx::AssertSqlSafe(sql), params)
        .fetch_optional(&mut **tx)
        .await;

    let updated_id = match result {
        Ok(Some(id)) => id,
        Ok(None) => {
            return Err(crate::i18n::status(
                tonic::Code::NotFound,
                "server-60de363f3674",
            ));
        }
        Err(e) => {
            if let Some(status) = dangling_link_status(&e, &column_mappings) {
                return Err(status);
            }
            if let Some(status) =
                crate::capabilities::registry().storage_error(&e, &capability_state)
            {
                return Err(status);
            }
            // These two say what the caller's own value was wrong about and
            // name no column, so the database's wording is safe to pass on.
            if let Some(db_err) = e.as_database_error()
                && matches!(db_err.code().as_deref(), Some("22P02" | "22003"))
            {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-b2f87e98cc99",
                    &[("v0", format!("{}", db_err.message()))],
                ));
            }
            // A database error names columns physically, so it is logged for
            // the operator and summarised for the caller.
            tracing::error!(error = %e, table = %table_name, "Row update failed");
            return Err(crate::error::internal("Failed to update the row"));
        }
    };

    for (script_id, effects) in ledger_effects_by_script {
        crate::quantity_ledger::reconcile_script_effects(
            &mut tx,
            &profile_name,
            table_def.id,
            updated_id,
            script_id,
            &final_context_data,
            &effects.quantity,
        )
        .await?;
        crate::boolean_ledger::reconcile_script_effects(
            &mut tx,
            &profile_name,
            table_def.id,
            updated_id,
            script_id,
            &final_context_data,
            &effects.boolean,
        )
        .await?;
    }

    for (physical_column, raw_value, source_timezone) in raw_temporal_updates {
        if let Some(raw_value) = raw_value {
            sqlx::query(
                r#"INSERT INTO table_temporal_raw_values
                   (table_definition_id, row_id, physical_column, raw_value, source_timezone)
                   VALUES ($1, $2, $3, $4, $5)
                   ON CONFLICT (table_definition_id, row_id, physical_column)
                   DO UPDATE SET raw_value = EXCLUDED.raw_value,
                                 source_timezone = EXCLUDED.source_timezone"#,
            )
            .bind(table_def.id)
            .bind(updated_id)
            .bind(physical_column)
            .bind(raw_value)
            .bind(source_timezone)
            .execute(&mut **tx)
            .await
            .map_err(|error| {
                crate::error::internal(format!("Failed to store raw temporal value: {}", error))
            })?;
        } else {
            sqlx::query(
                "DELETE FROM table_temporal_raw_values WHERE table_definition_id = $1 AND row_id = $2 AND physical_column = $3",
            )
            .bind(table_def.id)
            .bind(updated_id)
            .bind(physical_column)
            .execute(&mut **tx)
            .await
            .map_err(|error| crate::error::internal(format!("Failed to clear raw temporal value: {}", error)))?;
        }
    }

    let revision_sql = format!(
        "SELECT row_revision FROM {} current_source WHERE id = $1",
        qualified_table
    );
    let row_revision = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(revision_sql))
        .bind(updated_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to read updated row revision: {}", error))
        })?;
    let capability_output = crate::capabilities::registry()
        .row(
            &mut tx,
            crate::capabilities::RowPhase::AfterWrite,
            &crate::capabilities::RowContext {
                table: capability_table,
                mutation: crate::capabilities::RowMutation::Update,
                record_id: Some(updated_id),
                revision: row_revision,
                actor_id: selected_by_user_id,
                previous: Some(&current_row_data),
                changes: None,
                options: capability_values,
            },
        )
        .await?;
    enqueue_search_index_job(
        &mut tx,
        &profile_name,
        &table_name,
        updated_id,
        SearchIndexOperation::Upsert,
    )
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to persist search indexing job: {error}"))
    })?;
    if let TransactionScope::Owned(mut tx) = transaction {
        if let Some(options) = &capability_options {
            options.values().rows_written(&mut tx).await?;
        }
        tx.commit().await.map_err(|error| {
            crate::error::internal(format!("Failed to commit data transaction: {}", error))
        })?;
    }
    // Queue record for search index update
    let command = IndexCommand::AddOrUpdate(IndexCommandData {
        profile_name: profile_name.clone(),
        table_name: table_name.clone(),
        row_id: updated_id,
    });

    if owns_transaction {
        notify_indexer(indexer_tx, command);
    }

    let mut response = PutTableDataResponse {
        success: true,
        message: crate::i18n::text("server-final-70fe20558a8f").into(),
        updated_id,
        row_revision,
        module_records: Vec::new(),
    };
    crate::capabilities::registry().decorate_response(
        &capability_output,
        &mut crate::capabilities::RowResponse::Update(&mut response),
    );
    Ok(response)
}
