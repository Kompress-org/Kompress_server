// src/tables_data/operations/post_table_data.rs

use crate::table_definition::models::{is_ledger_backed, field_type_sql};
use common::proto::komp_ac::table_definition::ColumnDefinition;
use common::proto::komp_ac::tables_data::{PostTableDataRequest, PostTableDataResponse};
use prost_types::value::Kind;
use rust_decimal::Decimal;
use sha2::{Digest, Sha256};
use sqlx::postgres::PgArguments;
use sqlx::{Arguments, PgPool, Postgres, Transaction};
use std::collections::HashMap;
use std::time::Instant;
use tonic::Status;
use uuid::Uuid;

use crate::steel::execution;
use crate::table_validation::runtime::{load_runtime_validations, validate_post_input};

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
    money_from_decimal, parse_decimal_exact, round_money, validate_money_input,
};
use crate::column_types::phone_number::enrich_phone_values;
use crate::column_types::temporal::{
    TemporalType, add_null_for_sqlx, is_temporal_sql_type, parse_for_sqlx,
};
use crate::search::{
    IndexCommand, IndexCommandData, SearchIndexOperation, enqueue_search_index_job, notify_indexer,
};
use tokio::sync::mpsc;
use tracing::warn;

use super::computed_value::{ComparedValueSource, ComputedValues, request_value, values_match};
use super::integer_value::{bigint_column, integer_column};
use super::link_display::LinkDisplayCache;
use super::{
    TRANSACTION_MAX_ATTEMPTS, is_retryable_transaction_failure, wait_before_transaction_retry,
};
use super::{computed_value_mismatch_status, row_id_conflict_status};

pub(crate) enum TransactionScope<'pool, 'borrow> {
    Owned(Transaction<'pool, Postgres>),
    Borrowed(&'borrow mut Transaction<'pool, Postgres>),
}

impl<'pool, 'borrow> TransactionScope<'pool, 'borrow> {
    pub(crate) fn as_mut(&mut self) -> &mut Transaction<'pool, Postgres> {
        match self {
            Self::Owned(transaction) => transaction,
            Self::Borrowed(transaction) => transaction,
        }
    }
}

#[derive(sqlx::FromRow)]
struct TableDefinitionDataRecord {
    id: i64,
    columns: serde_json::Value,
}

#[derive(sqlx::FromRow)]
struct ScriptValidationRecord {
    id: i64,
    target_column: String,
    script: String,
}

/// Inserts new record into a table with validation through associated scripts.
///
/// This function handles creating new records in dynamically defined tables while:
/// - Validating permissions and column existence
/// - Executing validation scripts for computed columns
/// - Performing type-safe database insertions
/// - Maintaining search index consistency
pub async fn post_table_data(
    db_pool: &PgPool,
    request: PostTableDataRequest,
    indexer_tx: &mpsc::Sender<IndexCommand>,
) -> Result<PostTableDataResponse, Status> {
    post_table_data_for_timezone(db_pool, request, indexer_tx, "UTC", None).await
}

pub async fn post_table_data_for_timezone(
    db_pool: &PgPool,
    request: PostTableDataRequest,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    user_timezone: &str,
    phone_country: Option<&str>,
) -> Result<PostTableDataResponse, Status> {
    post_table_data_with_script_engine(
        db_pool,
        request,
        indexer_tx,
        true,
        user_timezone,
        phone_country,
        None,
        None,
        None,
        None,
        ComputedValues::Supplied,
    )
    .await
}

pub async fn post_table_data_idempotent_for_timezone(
    db_pool: &PgPool,
    request: PostTableDataRequest,
    actor_id: Uuid,
    idempotency_key: Uuid,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    user_timezone: &str,
    phone_country: Option<&str>,
) -> Result<PostTableDataResponse, Status> {
    post_table_data_idempotent_with_options_for_timezone(
        db_pool,
        request,
        None,
        actor_id,
        idempotency_key,
        indexer_tx,
        user_timezone,
        phone_country,
    )
    .await
}

pub(crate) async fn post_table_data_idempotent_with_options_for_timezone(
    db_pool: &PgPool,
    request: PostTableDataRequest,
    capability_options: Option<crate::capabilities::RowOptions>,
    actor_id: Uuid,
    idempotency_key: Uuid,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    user_timezone: &str,
    phone_country: Option<&str>,
) -> Result<PostTableDataResponse, Status> {
    let request_hash = post_request_hash(&request, capability_options.as_ref())?;
    post_table_data_with_script_engine(
        db_pool,
        request,
        indexer_tx,
        true,
        user_timezone,
        phone_country,
        capability_options,
        Some(actor_id),
        Some(PostIdempotency {
            actor_id,
            key: idempotency_key,
            request_hash,
        }),
        None,
        ComputedValues::Supplied,
    )
    .await
}

/// An idempotent insert by a server-side writer. Script-computed columns it
/// leaves out are filled with what the scripts compute; see [`ComputedValues`].
pub(crate) async fn post_table_data_server_computed(
    db_pool: &PgPool,
    request: PostTableDataRequest,
    actor_id: Uuid,
    idempotency_key: Uuid,
    indexer_tx: &mpsc::Sender<IndexCommand>,
) -> Result<PostTableDataResponse, Status> {
    let request_hash = post_request_hash(&request, None)?;
    post_table_data_with_script_engine(
        db_pool,
        request,
        indexer_tx,
        true,
        "UTC",
        None,
        None,
        Some(actor_id),
        Some(PostIdempotency {
            actor_id,
            key: idempotency_key,
            request_hash,
        }),
        None,
        ComputedValues::Server,
    )
    .await
}

#[derive(Clone)]
struct PostIdempotency {
    actor_id: Uuid,
    key: Uuid,
    request_hash: Vec<u8>,
}

fn post_request_hash(
    request: &PostTableDataRequest,
    capability_options: Option<&crate::capabilities::RowOptions>,
) -> Result<Vec<u8>, Status> {
    fn hash_bytes(hasher: &mut Sha256, value: &[u8]) {
        hasher.update((value.len() as u64).to_be_bytes());
        hasher.update(value);
    }

    let mut hasher = Sha256::new();
    hash_bytes(&mut hasher, request.profile_name.as_bytes());
    hash_bytes(&mut hasher, request.table_name.as_bytes());
    match capability_options {
        Some(options) => {
            hasher.update([1]);
            hash_bytes(&mut hasher, options.fingerprint());
        }
        None => hasher.update([0]),
    }

    let mut fields = request
        .data
        .iter()
        .map(|(name, value)| (common::alias::canonical_alias(name), value))
        .collect::<Vec<_>>();
    fields.sort_unstable_by(|left, right| left.0.cmp(&right.0));
    for (name, value) in fields {
        hash_bytes(&mut hasher, name.as_bytes());
        match &value.kind {
            Some(Kind::StringValue(value)) => {
                hasher.update([0]);
                hash_bytes(&mut hasher, value.as_bytes());
            }
            Some(Kind::NumberValue(value)) => {
                hasher.update([1]);
                hasher.update(value.to_bits().to_be_bytes());
            }
            Some(Kind::BoolValue(value)) => {
                hasher.update([2, u8::from(*value)]);
            }
            Some(Kind::NullValue(_)) => hasher.update([3]),
            None => hasher.update([4]),
            Some(Kind::StructValue(_)) | Some(Kind::ListValue(_)) => {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-533a8a2c5f10",
                    &[("v0", format!("{}", name))],
                ));
            }
        }
    }

    Ok(hasher.finalize().to_vec())
}

pub(crate) enum IncomingRow {
    /// A client request keyed by public column names.
    Public(HashMap<String, prost_types::Value>),
    /// A staged import row, whose link display columns are checked against
    /// the linked records.
    Import {
        data: crate::catalog::shared::row_data::PhysicalRow<prost_types::Value>,
        display_columns: Vec<String>,
        reference_match: common::proto::komp_ac::tables_data::ImportReferenceMatch,
    },
    /// A row a server-side module built, already keyed by physical column.
    Physical(crate::catalog::shared::row_data::PhysicalRow<prost_types::Value>),
}

/// One row inserted in a transaction the caller owns. The caller authorizes
/// the write and notifies the indexer after commit.
pub(crate) struct TransactionalInsert {
    pub profile_name: String,
    pub table_name: String,
    pub row: IncomingRow,
    pub computed: ComputedValues,
    pub actor: Uuid,
    pub user_timezone: String,
    pub phone_country: Option<String>,
}

async fn post_table_data_with_script_engine(
    db_pool: &PgPool,
    request: PostTableDataRequest,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    queue_index_update: bool,
    user_timezone: &str,
    phone_country: Option<&str>,
    capability_options: Option<crate::capabilities::RowOptions>,
    selected_by_user_id: Option<Uuid>,
    idempotency: Option<PostIdempotency>,
    mut link_display_cache: Option<&mut LinkDisplayCache>,
    computed: ComputedValues,
) -> Result<PostTableDataResponse, Status> {
    for attempt in 1..=TRANSACTION_MAX_ATTEMPTS {
        let result = post_table_data_attempt(
            db_pool,
            request.profile_name.clone(),
            request.table_name.clone(),
            IncomingRow::Public(request.data.clone()),
            indexer_tx,
            queue_index_update,
            user_timezone,
            phone_country,
            capability_options.clone(),
            selected_by_user_id,
            idempotency.clone(),
            link_display_cache.as_deref_mut(),
            None,
            computed,
        )
        .await;
        match result {
            Err(status)
                if attempt < TRANSACTION_MAX_ATTEMPTS
                    && is_retryable_transaction_failure(&status) =>
            {
                warn!(attempt, "Retrying table-data insert transaction");
                wait_before_transaction_retry(attempt).await;
            }
            result => return result,
        }
    }
    Err(crate::error::internal(
        "Insert transaction retry loop exhausted",
    ))
}

/// Inserts inside the caller's transaction. The caller chooses its isolation
/// level, commits it and notifies the indexer after commit. Writes that carry
/// module row options go through `RowBatch`, which does all of that.
pub(crate) async fn insert_row_in_transaction(
    db_pool: &PgPool,
    transaction: &mut Transaction<'_, Postgres>,
    insert: TransactionalInsert,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    link_display_cache: &mut LinkDisplayCache,
) -> Result<PostTableDataResponse, Status> {
    insert_row_in_transaction_with_options(
        db_pool, transaction, insert, indexer_tx, link_display_cache, None,
    )
    .await
}

/// Only `RowBatch` lends its transaction with row options, because it runs
/// `rows_written` for them before commit.
pub(super) async fn insert_row_in_transaction_with_options(
    db_pool: &PgPool,
    transaction: &mut Transaction<'_, Postgres>,
    insert: TransactionalInsert,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    link_display_cache: &mut LinkDisplayCache,
    options: Option<crate::capabilities::RowOptions>,
) -> Result<PostTableDataResponse, Status> {
    post_table_data_attempt(
        db_pool,
        insert.profile_name,
        insert.table_name,
        insert.row,
        indexer_tx,
        false,
        &insert.user_timezone,
        insert.phone_country.as_deref(),
        options,
        Some(insert.actor),
        None,
        Some(link_display_cache),
        Some(transaction),
        insert.computed,
    )
    .await
}

async fn post_table_data_attempt(
    db_pool: &PgPool,
    profile_name: String,
    table_name: String,
    input: IncomingRow,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    queue_index_update: bool,
    user_timezone: &str,
    phone_country: Option<&str>,
    capability_options: Option<crate::capabilities::RowOptions>,
    selected_by_user_id: Option<Uuid>,
    idempotency: Option<PostIdempotency>,
    mut link_display_cache: Option<&mut LinkDisplayCache>,
    mut external_transaction: Option<&mut Transaction<'_, Postgres>>,
    computed: ComputedValues,
) -> Result<PostTableDataResponse, Status> {
    let request_started = Instant::now();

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

    let table_def = sqlx::query_as::<_, TableDefinitionDataRecord>(
        r#"SELECT id, columns FROM table_definitions WHERE id = $1"#,
    )
    .bind(resolved.table_definition_id)
    .fetch_optional(db_pool)
    .await
    .map_err(|e| crate::error::internal(format!("Table lookup error: {}", e)))?;
    let table_def = table_def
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
    let mut import_display_columns = None;
    let mut reference_match = common::proto::komp_ac::tables_data::ImportReferenceMatch::Key;
    let mut data = match input {
        IncomingRow::Import {
            data,
            display_columns,
            reference_match: mode,
        } => {
            reference_match = mode;
            import_display_columns = Some(display_columns);
            data
        }
        IncomingRow::Public(data) => crate::catalog::shared::row_data::PhysicalRow::from_public(
            data,
            &column_names,
            &["deleted"],
        )?,
        IncomingRow::Physical(data) => data,
    };
    let import_assertions = if import_display_columns.is_some() {
        let transaction = external_transaction
            .as_deref_mut()
            .ok_or_else(|| crate::error::internal("Import requires a transaction"))?;
        Some(
            super::link_projections::take_import_assertions(transaction, table_def.id, &mut data)
                .await?,
        )
    } else {
        None
    };
    validate_user_maintained_system_table_write(
        &table_name,
        data.keys().map(String::as_str),
        true,
    )?;
    let stored_columns = crate::catalog::shared::row_data::physical_column_definitions(
        &stored_columns,
        &column_mappings,
    )?;
    let stored_columns = stored_columns.into_iter()
        .map(crate::table_definition::models::ColumnDeclaration::from_request)
        .collect::<Result<Vec<_>, _>>()?;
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

    let money_mappings = column_mappings
        .iter()
        .map(|mapping| (mapping.physical_name.as_str(), mapping))
        .collect::<HashMap<_, _>>();

    let mut columns = Vec::new();
    let mut logical_types = HashMap::new();
    for col_def in &stored_columns {
        let col_name = col_def.name.clone();
        let sql_type = field_type_sql(&col_def.field_type).ok_or_else(|| {
            crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-d6c075c2ad9e",
                &[
                    ("v0", format!("{}", col_name)),
                    ("detail1", format!("Unsupported compound field type")),
                ],
            )
        })?;
        logical_types.insert(col_name.clone(), col_def.field_type.clone());
        columns.push((col_name, sql_type));
    }
    let column_types: HashMap<String, String> = columns.iter().cloned().collect();
    let validation_column_types = column_types
        .iter()
        .map(|(name, sql_type)| {
            let validation_type = logical_types
                .get(name)
                .and_then(|field_type| crate::capabilities::registry().validation_type(field_type))
                .map(str::to_string)
                .unwrap_or_else(|| sql_type.clone());
            (name.clone(), validation_type)
        })
        .collect::<HashMap<_, _>>();
    let mut raw_temporal_values: Vec<(String, String, Option<String>)> = Vec::new();
    // Which column is a phone's country, or an IBAN's BBAN, is what the table
    // recorded when the columns were created -- so a renamed companion, or a
    // renamed parent, is still found.
    let companions = CompanionColumns::from_mappings(&column_mappings);
    super::link_projections::reject_user_writes(db_pool, table_def.id, &data).await?;
    enrich_phone_values(&mut data, &logical_types, &companions, phone_country, true)?;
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
                reference_match,
                table: capability_table,
                mutation: crate::capabilities::RowMutation::Insert,
                columns: &stored_columns,
                names: &column_names,
                data: &mut data,
                options: capability_values,
            },
        )
        .await?;

    if let Some(mut display_columns) = import_display_columns {
        let bindings = crate::capabilities::registry()
            .load_value_bindings(db_pool, table_def.id)
            .await?;
        let imports = bindings.import_bindings();
        display_columns.retain(|name| !imports.iter().any(|binding| name == binding.physical_name));
        super::link_display::resolve_import_link_display_values(
            db_pool,
            table_def.id,
            &display_columns,
            &mut data,
            link_display_cache.as_deref_mut(),
        )
        .await?;
        if let Some(assertions) = import_assertions {
            let transaction = external_transaction
                .as_deref_mut()
                .ok_or_else(|| crate::error::internal("Import requires a transaction"))?;
            super::link_projections::verify_import_assertions(
                transaction,
                table_def.id,
                &data,
                assertions,
            )
            .await?;
        }
    }

    // A link may arrive as the name its target displays rows under rather than
    // as that row's id. This runs after the account binding, which resolves its
    // own kind of name for the one link that has one, and before everything
    // else -- so the validations, the scripts, the version pin and the insert
    // all work in ids alone, unaware a name was ever given.
    super::link_display::resolve_link_display_values(
        db_pool,
        table_def.id,
        &stored_columns,
        &mut data,
        link_display_cache,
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

    let mut string_data_for_scripts =
        crate::catalog::shared::row_data::PhysicalRow::from_storage(HashMap::new());
    for (key, proto_value) in data.iter() {
        let str_val = match &proto_value.kind {
            Some(Kind::StringValue(s)) => s.to_string(),
            Some(Kind::NumberValue(n)) => n.to_string(),
            Some(Kind::BoolValue(b)) => b.to_string(),
            Some(Kind::NullValue(_)) | None => String::new(),
            Some(Kind::StructValue(_)) | Some(Kind::ListValue(_)) => {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-c1bc2dfe8987",
                    &[("v0", format!("{}", key))],
                ));
            }
        };
        string_data_for_scripts.insert(key.clone(), str_val);
    }

    // Execute validation scripts and every resulting write in one transaction. Bulk/import
    // callers lend us their transaction; ordinary single-row posts own and commit one here.
    let owns_transaction = external_transaction.is_none();
    let mut transaction = match external_transaction {
        Some(transaction) => TransactionScope::Borrowed(transaction),
        None => TransactionScope::Owned(db_pool.begin().await.map_err(|error| {
            crate::error::internal(format!("Failed to start data transaction: {}", error))
        })?),
    };
    let transaction_started = Instant::now();
    let pre_transaction_ms = request_started.elapsed().as_millis();
    // Quantity projections use explicit target-row and per-ledger locks. READ COMMITTED lets a
    // waiter see the balance committed by the lock holder instead of aborting its stale snapshot.
    if owns_transaction {
        sqlx::query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
            .execute(&mut **transaction.as_mut())
            .await
            .map_err(|error| {
                crate::error::internal(format!("Failed to isolate data transaction: {}", error))
            })?;
    }
    let tx = transaction.as_mut();

    let capability_state = crate::capabilities::registry()
        .prepare_write(
            &mut *tx,
            &mut crate::capabilities::RowInput {
                reference_match,
                table: capability_table,
                mutation: crate::capabilities::RowMutation::Insert,
                columns: &stored_columns,
                names: &column_names,
                data: &mut data,
                options: capability_values,
            },
        )
        .await?;
    let link_writes =
        super::link_projections::resolve_writes(&mut *tx, table_def.id, &data, None).await?;
    let link_version_writes = link_writes.versions;
    let projection_writes = link_writes.projections;
    let mut validation_data = data.clone();
    validation_data.extend(super::link_projections::validation_values(
        &projection_writes,
    ));
    validate_post_input(&validations, &validation_column_types, &validation_data)?;
    for projection in &projection_writes {
        string_data_for_scripts.insert(
            projection.output_physical_name.clone(),
            projection.text.clone().unwrap_or_default(),
        );
    }
    if let Some(idempotency) = &idempotency {
        let reserved = sqlx::query(
            r#"INSERT INTO table_data_post_idempotency
               (actor_id, idempotency_key, profile_name, table_name, request_hash)
               VALUES ($1, $2, $3, $4, $5)
               ON CONFLICT (actor_id, idempotency_key) DO NOTHING"#,
        )
        .bind(idempotency.actor_id)
        .bind(idempotency.key)
        .bind(&profile_name)
        .bind(&table_name)
        .bind(&idempotency.request_hash)
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to reserve idempotency key: {}", error))
        })?
        .rows_affected()
            == 1;

        if !reserved {
            let previous =
                sqlx::query_as::<_, (String, String, Vec<u8>, Option<i64>, Option<i64>)>(
                    r#"SELECT profile_name, table_name, request_hash, inserted_id, row_revision
                   FROM table_data_post_idempotency
                   WHERE actor_id = $1 AND idempotency_key = $2"#,
                )
                .bind(idempotency.actor_id)
                .bind(idempotency.key)
                .fetch_one(&mut **tx)
                .await
                .map_err(|error| {
                    crate::error::internal(format!("Failed to read idempotent result: {}", error))
                })?;

            if previous.0 != profile_name
                || previous.1 != table_name
                || previous.2 != idempotency.request_hash
            {
                return Err(crate::i18n::status(
                    tonic::Code::FailedPrecondition,
                    "server-d186595a99cf",
                ));
            }

            let (Some(inserted_id), Some(row_revision)) = (previous.3, previous.4) else {
                return Err(crate::error::internal(
                    "Committed idempotency record has no stored result",
                ));
            };
            // Returning drops an owned transaction (which SQLx rolls back). This path is never
            // used by an import transaction because staged rows do not carry idempotency keys.
            return Ok(PostTableDataResponse {
                success: true,
                message: crate::i18n::text("server-final-8cc6a63a691d").into(),
                inserted_id,
                row_revision,
                module_records: Vec::new(),
            });
        }
    }
    let phase_start = Instant::now();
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
    let script_fetch_ms = phase_start.elapsed().as_millis();

    let mut ledger_effects_by_script = Vec::new();
    let mut script_execution_ms = 0;
    let mut script_context_ms = 0;
    let mut script_engine_ms = 0;
    for script_record in scripts {
        let script_id = script_record.id;
        let target_column = script_record.target_column;
        let target_label = column_names.alias(&target_column)?;
        let target_sql_type = column_types.get(&target_column).ok_or_else(|| {
            crate::error::internal(format!(
                "Script target column '{}' has no SQL type",
                target_column
            ))
        })?;
        let target_mapping = money_mappings.get(target_column.as_str()).ok_or_else(|| {
            crate::error::internal(format!(
                "Script target column '{}' has no column mapping",
                target_column
            ))
        })?;

        // Script target columns are required for INSERT, unless the server
        // supplies computed values for this writer.
        let user_value = match string_data_for_scripts.get(&target_column) {
            Some(value) => Some(value.clone()),
            None if computed == ComputedValues::Server => None,
            None => {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-15659259e089",
                    &[("v0", format!("{}", target_column))],
                ));
            }
        };

        // Execute script to calculate expected value
        let phase_start = Instant::now();
        let script_context = crate::steel::snapshot::prepare_script_context(
            &mut *tx,
            script_record.id,
            &storage_schema_name,
            &table_name,
            None,
            &string_data_for_scripts,
            &HashMap::new(),
            &HashMap::new(),
        )
        .await?;
        let context_elapsed_ms = phase_start.elapsed().as_millis();
        script_context_ms += context_elapsed_ms;
        let script_engine_started = Instant::now();
        let script_result = execution::execute_script_with_reused_engine(
            script_record.script,
            "STRINGS",
            script_context,
        )
        .await
        .map_err(|e| {
            crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-bd3109af328e",
                &[
                    ("v0", format!("{}", target_label)),
                    ("detail1", format!("{}", e)),
                ],
            )
        })?;
        let elapsed_ms = phase_start.elapsed().as_millis();
        script_engine_ms += script_engine_started.elapsed().as_millis();
        script_execution_ms += elapsed_ms;

        let (mut script_output, effects) = script_result.into_strings_and_ledger_effects();
        ledger_effects_by_script.push((script_id, effects));

        let expected_value = script_output
            .pop()
            .ok_or_else(|| crate::error::internal("Script returned no values"))?;

        let Some(user_value) = user_value else {
            data.insert(
                target_column.clone(),
                request_value(target_sql_type, &expected_value)?,
            );
            string_data_for_scripts.insert(target_column, expected_value);
            continue;
        };
        if !values_match(
            &user_value,
            &expected_value,
            target_sql_type,
            target_mapping,
            ComparedValueSource::Request,
        )? {
            return Err(computed_value_mismatch_status(crate::i18n::text_args(
                "server-detail-03b9bf6b9b80",
                &[
                    ("v0", format!("{}", target_label)),
                    ("v1", format!("{}", expected_value)),
                    ("v2", format!("{}", user_value)),
                ],
            )));
        }
    }

    // Build parameterized INSERT query with type-safe parameter binding
    let mut params = PgArguments::default();
    let mut columns_list = Vec::new();
    let mut placeholders = Vec::new();
    let mut param_idx = 1;

    crate::capabilities::registry()
        .row(
            &mut *tx,
            crate::capabilities::RowPhase::BeforeWrite,
            &crate::capabilities::RowContext {
                table: capability_table,
                mutation: crate::capabilities::RowMutation::Insert,
                record_id: None,
                revision: 0,
                actor_id: selected_by_user_id,
                previous: None,
                changes: Some(&data),
                options: capability_values,
            },
        )
        .await?;

    for (col, proto_value) in data.into_inner() {
        let column_label = if system_columns_set.contains(col.as_str()) {
            col.as_str()
        } else {
            column_names.alias(&col)?
        };
        let sql_column_name = col.as_str();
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
                        add_null_for_sqlx(&mut params, TemporalType::try_from(field_type)?)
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

                columns_list.push(format!("\"{}\"", sql_column_name));
                placeholders.push(source.write_parameter(sql_column_name, param_idx));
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
                    let temporal_type = TemporalType::try_from(field_type)?;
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
                    raw_temporal_values.push((
                        sql_column_name.to_string(),
                        value.clone(),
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
                // Decimal values must be provided as strings for precise parsing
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
                    // Reject other types to ensure precise decimal handling
                    _ => {
                        return Err(crate::i18n::status_args(
                            tonic::Code::InvalidArgument,
                            "server-template-696d4792dd1f",
                            &[("v0", format!("{}", column_label))],
                        ));
                    }
                };
                let decimal_val = if let Some(mapping) = money_mappings
                    .get(col.as_str())
                    .filter(|mapping| mapping.field_type.is_money())
                {
                    let currency = mapping.currency.as_deref().ok_or_else(|| {
                        crate::error::internal(format!(
                            "MONEY column '{}' is missing its currency",
                            column_label
                        ))
                    })?;
                    let rounding = mapping.rounding;
                    *round_money(
                        money_from_decimal(decimal_val, currency)
                            .map_err(crate::error::internal)?,
                        rounding,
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

        columns_list.push(format!("\"{}\"", sql_column_name));
        placeholders.push(source.write_parameter(sql_column_name, param_idx));
        param_idx += 1;
    }

    for projection in projection_writes {
        projection.add_to(&mut params)?;
        columns_list.push(super::link_projections::quote(
            &projection.output_physical_name,
        ));
        placeholders.push(source.projection_parameter(
            &projection.output_physical_name,
            param_idx,
            &projection.sql_type,
        ));
        param_idx += 1;
    }

    for (version_column, version) in link_version_writes {
        params.add(version).map_err(|e| {
            crate::error::internal(format!("Failed to add link version parameter: {}", e))
        })?;
        columns_list.push(format!("\"{}\"", version_column));
        placeholders.push(format!("${}", param_idx));
        param_idx += 1;
    }

    if let Some(owner) = source.owner_column() {
        params.add(schema_id).map_err(crate::error::internal)?;
        columns_list.push(super::link_projections::quote(owner));
        placeholders.push(format!("${param_idx}"));
    }

    if columns_list.is_empty() {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-c515ecaf3da8",
        ));
    }

    // SQL INJECTION chatgpt said its safe I didnt verify
    let sql = format!(
        "INSERT INTO {} ({}) VALUES ({}) RETURNING id",
        physical_table,
        columns_list.join(", "),
        placeholders.join(", ")
    );

    let phase_start = Instant::now();
    let result = sqlx::query_scalar_with::<_, i64, _>(sqlx::AssertSqlSafe(sql), params)
        .fetch_one(&mut **tx)
        .await;
    let insert_ms = phase_start.elapsed().as_millis();

    let inserted_id = match result {
        Ok(id) => id,
        Err(e) => {
            if let Some(status) = dangling_link_status(&e, &column_mappings) {
                return Err(status);
            }
            if let Some(status) =
                crate::capabilities::registry().storage_error(&e, &capability_state)
            {
                return Err(status);
            }
            if let Some(db_err) = e.as_database_error() {
                match db_err.code().as_deref() {
                    // Says what the caller's own value was wrong about and
                    // names no column, so its wording is safe to pass on.
                    Some("22P02" | "22003") => {
                        return Err(crate::i18n::status_args(
                            tonic::Code::InvalidArgument,
                            "server-template-b2f87e98cc99",
                            &[("v0", format!("{}", db_err.message()))],
                        ));
                    }
                    Some("42P01") => {
                        return Err(crate::error::internal(format!(
                            "Table '{}' is defined but does not physically exist in the database as {}",
                            table_name, qualified_table
                        )));
                    }
                    Some("23505")
                        if db_err
                            .constraint()
                            .is_some_and(|constraint| constraint.ends_with("_pkey")) =>
                    {
                        return Err(row_id_conflict_status(crate::i18n::text_args(
                            "server-detail-d7b22c6a8dad",
                            &[("v0", format!("{}", table_name))],
                        )));
                    }
                    _ => {}
                }
            }
            // A database error names columns physically, so it is recorded
            // under the reference returned to the caller, but never returned
            // to the caller itself.
            return Err(crate::error::internal(format!(
                "Row insert failed for table '{table_name}': {e}"
            )));
        }
    };

    let quantity_reconciliation_started = Instant::now();
    for (script_id, effects) in ledger_effects_by_script {
        crate::quantity_ledger::reconcile_script_effects(
            &mut *tx,
            &profile_name,
            table_def.id,
            inserted_id,
            script_id,
            &string_data_for_scripts,
            &effects.quantity,
        )
        .await?;
        crate::boolean_ledger::reconcile_script_effects(
            &mut *tx,
            &profile_name,
            table_def.id,
            inserted_id,
            script_id,
            &string_data_for_scripts,
            &effects.boolean,
        )
        .await?;
    }
    let quantity_reconciliation_ms = quantity_reconciliation_started.elapsed().as_millis();

    for (physical_column, raw_value, source_timezone) in raw_temporal_values {
        sqlx::query(
            r#"INSERT INTO table_temporal_raw_values
               (table_definition_id, row_id, physical_column, raw_value, source_timezone)
               VALUES ($1, $2, $3, $4, $5)"#,
        )
        .bind(table_def.id)
        .bind(inserted_id)
        .bind(physical_column)
        .bind(raw_value)
        .bind(source_timezone)
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to store raw temporal value: {}", error))
        })?;
    }

    let revision_sql = format!(
        "SELECT row_revision FROM {} current_source WHERE id = $1",
        qualified_table
    );
    let row_revision = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(revision_sql.clone()))
        .bind(inserted_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to read inserted row revision: {}", error))
        })?;
    let capability_output = crate::capabilities::registry()
        .row(
            &mut *tx,
            crate::capabilities::RowPhase::AfterWrite,
            &crate::capabilities::RowContext {
                table: capability_table,
                mutation: crate::capabilities::RowMutation::Insert,
                record_id: Some(inserted_id),
                revision: row_revision,
                actor_id: selected_by_user_id,
                previous: None,
                changes: None,
                options: capability_values,
            },
        )
        .await?;
    let row_revision = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(revision_sql))
        .bind(inserted_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
    enqueue_search_index_job(
        &mut *tx,
        &profile_name,
        &table_name,
        inserted_id,
        SearchIndexOperation::Upsert,
    )
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to persist search indexing job: {error}"))
    })?;
    if let Some(idempotency) = &idempotency {
        let updated = sqlx::query(
            r#"UPDATE table_data_post_idempotency
               SET inserted_id = $2, row_revision = $3
               WHERE actor_id = $4 AND idempotency_key = $1"#,
        )
        .bind(idempotency.key)
        .bind(inserted_id)
        .bind(row_revision)
        .bind(idempotency.actor_id)
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to store idempotent result: {}", error))
        })?
        .rows_affected();
        if updated != 1 {
            return Err(crate::error::internal(
                "Failed to match reserved idempotency key",
            ));
        }
    }
    if let TransactionScope::Owned(mut tx) = transaction {
        if let Some(options) = &capability_options {
            options.values().rows_written(&mut tx).await?;
        }
        tx.commit().await.map_err(|error| {
            crate::error::internal(format!("Failed to commit data transaction: {}", error))
        })?;
    }
    if std::env::var_os("BENCHMARK_ORDER_LINE_TIMINGS").is_some()
        && table_name == "sales_order_lines"
    {
        warn!(
            pre_transaction_ms,
            transaction_ms = transaction_started.elapsed().as_millis(),
            script_fetch_ms,
            script_execution_ms,
            script_context_ms,
            script_engine_ms,
            insert_ms,
            quantity_reconciliation_ms,
            total_ms = request_started.elapsed().as_millis(),
            "Order-line benchmark timing"
        );
    }
    if queue_index_update {
        // Queue record for search index update
        let command = IndexCommand::AddOrUpdate(IndexCommandData {
            profile_name: profile_name.clone(),
            table_name: table_name.clone(),
            row_id: inserted_id,
        });

        notify_indexer(indexer_tx, command);
    }

    let mut response = PostTableDataResponse {
        success: true,
        message: crate::i18n::text("server-final-8cc6a63a691d").into(),
        inserted_id,
        row_revision,
        module_records: Vec::new(),
    };
    crate::capabilities::registry().decorate_response(
        &capability_output,
        &mut crate::capabilities::RowResponse::Insert(&mut response),
    );
    Ok(response)
}

#[cfg(test)]
mod capability_tests {
    use super::*;
    use crate::capabilities::RowOptionsRequest;

    #[test]
    fn idempotency_includes_domain_options_and_ignores_input_map_order() {
        let value = |text: &str| prost_types::Value {
            kind: Some(Kind::StringValue(text.to_string())),
        };
        let mut request = PostTableDataRequest {
            profile_name: "books".to_string(),
            table_name: "entries".to_string(),
            data: HashMap::from([("a".to_string(), value("1")), ("b".to_string(), value("2"))]),
        };
        let first =
            RowOptionsRequest::Accounting(crate::currency_conversion::CurrencyConversionOptions {
                module_id: "exchange_rates".into(),
                options_json: "{}".into(),
            })
            .prepare();
        let second =
            RowOptionsRequest::Accounting(crate::currency_conversion::CurrencyConversionOptions {
                module_id: "exchange_rates".into(),
                options_json: "{\"policy\":\"custom\"}".into(),
            })
            .prepare();
        let hash = post_request_hash(&request, Some(&first)).unwrap();
        assert_ne!(hash, post_request_hash(&request, Some(&second)).unwrap());
        assert_ne!(hash, post_request_hash(&request, None).unwrap());
        request.data =
            HashMap::from([("b".to_string(), value("2")), ("a".to_string(), value("1"))]);
        assert_eq!(
            hash,
            post_request_hash(&request, Some(&first.clone())).unwrap()
        );
    }
}

/// Inserts run inside spawned tasks (the eshop worker) and boxed gRPC
/// futures. Script engines never live in these futures, so proving them `Send`
/// stays within the compiler's default recursion limit in every feature set.
#[cfg(test)]
#[allow(dead_code)]
fn insert_futures_are_send(
    db_pool: &PgPool,
    transaction: &mut Transaction<'_, Postgres>,
    insert: TransactionalInsert,
    request: PostTableDataRequest,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    link_display_cache: &mut LinkDisplayCache,
) {
    fn assert_send<T: Send>(_: &T) {}
    assert_send(&insert_row_in_transaction(
        db_pool,
        transaction,
        insert,
        indexer_tx,
        link_display_cache,
    ));
    assert_send(&post_table_data_server_computed(
        db_pool,
        request,
        Uuid::nil(),
        Uuid::nil(),
        indexer_tx,
    ));
}
