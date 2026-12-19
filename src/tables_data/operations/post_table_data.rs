// src/tables_data/operations/post_table_data.rs

use crate::table_definition::models::is_ledger_backed;
use common::blueprint::ScriptEnforcement;
use common::proto::kompress::common::cell_value::Kind;
use common::proto::kompress::table_definition::ColumnDefinition;
use common::proto::kompress::tables_data::{PostTableDataRequest, PostTableDataResponse};
use sha2::{Digest, Sha256};
use sqlx::postgres::PgArguments;
use sqlx::{Arguments, PgPool, Postgres, Transaction};
use std::collections::HashMap;
use std::time::Instant;
use tonic::Status;
use uuid::Uuid;

use crate::steel::execution;
use crate::table_validation::runtime::{load_runtime_validations, validate_post_input};

use crate::catalog::shared::cell::Cell;
use super::script_overrides::ScriptWrite;
use crate::catalog::shared::column_mapping::{
    CompanionColumns, dangling_link_status, duplicate_value_status, load_table_column_mappings,
};
use crate::catalog::shared::system_table::{
    reject_system_table_rows_by_name, validate_user_maintained_system_table_write,
};
use crate::column_types::credit_card::validate_credit_card_values;
use crate::column_types::email_address::validate_email_address_values;
use crate::column_types::gtin::validate_gtin_values;
use crate::column_types::iban::enrich_iban_values;
use crate::column_types::money::validate_money_input;
use crate::column_types::phone_number::enrich_phone_values;
use crate::column_types::storage::Storage;
use crate::search::{
    IndexCommand, IndexCommandData, SearchIndexOperation, enqueue_search_index_job, notify_indexer,
};
use tokio::sync::mpsc;
use tracing::warn;

use super::cell_binding::{BoundColumn, bind_cell};
use super::computed_value::{ComparedValueSource, ComputedValues, request_value, values_match};
use crate::catalog::shared::link_paths::LinkDisplayCache;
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

/// Owned inserts must participate in the owner's serializable delete check:
/// a waiting delete can already have a snapshot from before the child insert.
/// Also checks whether rows of any of `table_definition_ids` feed a script's related
/// aggregate: as the scripted table, the aggregated table or a table on the
/// aggregate's path. Such writes run SERIALIZABLE, so that concurrent writes
/// cannot each validate an aggregate that misses the other's row.
///
/// A path names its tables, not their ids, so a same-named table of another
/// profile matches too; that only costs it the stricter isolation.
pub(crate) async fn requires_serializable_insert(
    executor: impl sqlx::PgExecutor<'_>,
    table_definition_ids: &[i64],
) -> Result<bool, Status> {
    sqlx::query_scalar::<_, bool>(
        r#"SELECT EXISTS (
               SELECT 1 FROM table_definitions WHERE id = ANY($1)
                 AND lifecycle_policy->>'owner_link_column' IS NOT NULL
           ) OR EXISTS (
               SELECT 1 FROM script_dependencies dependency
               JOIN table_definitions written ON written.id = ANY($1)
               WHERE dependency.dependency_type = 'related_aggregate'
                 AND (dependency.source_table_id = written.id
                      OR dependency.target_table_id = written.id
                      OR EXISTS (SELECT 1 FROM jsonb_array_elements(dependency.context_info -> 'path') hop
                                 WHERE written.table_name IN (hop ->> 'from_table', hop ->> 'to_table', hop ->> 'fk_source_table')))
           )"#,
    )
    .bind(table_definition_ids)
    .fetch_one(executor)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to determine insert isolation: {error}"))
    })
}

struct TableDefinitionDataRecord {
    id: i64,
    columns: serde_json::Value,
}

struct ScriptValidationRecord {
    id: i64,
    target_column: String,
    script: String,
    enforcement: ScriptEnforcement,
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
    let request_hash = post_request_hash(&request, capability_options.as_ref());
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
    options: Option<crate::capabilities::RowOptions>,
) -> Result<PostTableDataResponse, Status> {
    let request_hash = post_request_hash(&request, options.as_ref());
    post_table_data_with_script_engine(
        db_pool,
        request,
        indexer_tx,
        true,
        "UTC",
        None,
        options,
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
) -> Vec<u8> {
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
            None => hasher.update([0]),
            Some(Kind::Empty(_)) => hasher.update([1]),
            Some(Kind::Text(text)) => {
                hasher.update([2]);
                hash_bytes(&mut hasher, text.as_bytes());
            }
            Some(Kind::Boolean(value)) => hasher.update([3, u8::from(*value)]),
            Some(Kind::Integer(value)) => {
                hasher.update([4]);
                hasher.update(value.to_be_bytes());
            }
            Some(Kind::Decimal(text)) => {
                hasher.update([5]);
                hash_bytes(&mut hasher, text.as_bytes());
            }
            Some(Kind::Money(money)) => {
                hasher.update([6]);
                hash_bytes(&mut hasher, money.amount.as_bytes());
                hash_bytes(&mut hasher, money.currency.as_bytes());
            }
            Some(Kind::Temporal(text)) => {
                hasher.update([7]);
                hash_bytes(&mut hasher, text.as_bytes());
            }
            Some(Kind::Link(link)) => {
                hasher.update([8]);
                hasher.update(link.id.to_be_bytes());
                match link.version {
                    Some(version) => {
                        hasher.update([1]);
                        hasher.update(version.to_be_bytes());
                    }
                    None => hasher.update([0]),
                }
            }
            Some(Kind::ManualScript(_) | Kind::ResetScript(_)) => {
                use prost::Message;
                hasher.update([9]);
                hash_bytes(&mut hasher, &value.encode_to_vec());
            }
        }
    }

    hasher.finalize().to_vec()
}

pub(crate) enum IncomingRow<'a> {
    /// A client request keyed by public column names.
    Public(HashMap<String, common::proto::kompress::common::CellValue>),
    /// A staged import row, whose matched link columns are looked up in the
    /// linked records.
    Import {
        data: crate::catalog::shared::row_data::PhysicalRow<Cell>,
        links: crate::tables_data::import::link_matching::ImportRowLinks<'a>,
        reference_match: common::proto::kompress::tables_data::ImportReferenceMatch,
    },
    /// Editable data and trusted COPIED values read by the duplication planner.
    Duplicate {
        data: crate::catalog::shared::row_data::PhysicalRow<Cell>,
        stored_instants: std::collections::HashSet<String>,
        original: Option<(i64, super::record_duplicate::OriginalTerms)>,
        rates: &'a [crate::column_types::conversion::SavedConversion],
        review: super::record_duplicate::LedgerReview<'a>,
    },
    /// Recreate an explicitly selected missing item. All inputs and copied
    /// terms are read from the verified historical row by the restore planner.
    Restore {
        data: crate::catalog::shared::row_data::PhysicalRow<Cell>,
        terms: &'a super::copied_fields::Plan,
        snapshot: &'a serde_json::Value,
    },
    /// A row a server-side module built, already keyed by physical column.
    Physical(crate::catalog::shared::row_data::PhysicalRow<Cell>),
}

/// One row inserted in a transaction the caller owns. The caller authorizes
/// the write and notifies the indexer after commit.
pub(crate) struct TransactionalInsert<'a> {
    pub profile_name: String,
    pub table_name: String,
    pub row: IncomingRow<'a>,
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
        let result = Box::pin(post_table_data_attempt(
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
        ))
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
    insert: TransactionalInsert<'_>,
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
    insert: TransactionalInsert<'_>,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    link_display_cache: &mut LinkDisplayCache,
    options: Option<crate::capabilities::RowOptions>,
) -> Result<PostTableDataResponse, Status> {
    Box::pin(post_table_data_attempt(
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
    ))
    .await
}

async fn post_table_data_attempt(
    db_pool: &PgPool,
    profile_name: String,
    table_name: String,
    input: IncomingRow<'_>,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    queue_index_update: bool,
    user_timezone: &str,
    phone_country: Option<&str>,
    capability_options: Option<crate::capabilities::RowOptions>,
    selected_by_user_id: Option<Uuid>,
    idempotency: Option<PostIdempotency>,
    link_display_cache: Option<&mut LinkDisplayCache>,
    external_transaction: Option<&mut Transaction<'_, Postgres>>,
    computed: ComputedValues,
) -> Result<PostTableDataResponse, Status> {
    let request_started = Instant::now();

    // Execute validation scripts and every resulting write in one transaction. Bulk/import
    // callers lend us their transaction; ordinary single-row posts own and commit one here.
    let owns_transaction = external_transaction.is_none();
    // The isolation level has to be set before the transaction's first query,
    // so whether the table feeds a related aggregate is read ahead of it and
    // checked again once the table definition is locked.
    let serializable = owns_transaction
        && match crate::catalog::shared::table_resolution::resolve_visible_table(
            db_pool,
            &profile_name,
            &table_name,
        )
        .await
        {
            Ok(resolved) => {
                requires_serializable_insert(db_pool, &[resolved.table_definition_id]).await?
            }
            // The transaction below reports why the table cannot be resolved.
            Err(_) => false,
        };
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
    // A table feeding a related aggregate runs SERIALIZABLE instead: two inserts must not each
    // validate an aggregate that misses the other's row.
    if owns_transaction {
        let isolation = if serializable {
            "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE"
        } else {
            "SET TRANSACTION ISOLATION LEVEL READ COMMITTED"
        };
        sqlx::query(isolation)
            .execute(&mut **transaction.as_mut())
            .await
            .map_err(|error| {
                crate::error::internal(format!("Failed to isolate data transaction: {}", error))
            })?;
    }
    let tx = transaction.as_mut();

    // Fetch schema and table metadata inside the transaction, after the table
    // definition is locked, so the row is checked against the definition it is
    // written under.
    crate::catalog::shared::table_resolution::require_data_scope(&mut **tx, &profile_name).await?;
    let resolved = crate::catalog::shared::table_resolution::resolve_visible_table(
        &mut **tx,
        &profile_name,
        &table_name,
    )
    .await?;
    // Keep ledger postings stable for the entire row write.
    crate::catalog::repo::tables::lock_for_share(&mut **tx, resolved.table_definition_id)
        .await
        .map_err(crate::error::internal)?;
    if owns_transaction
        && !serializable
        && requires_serializable_insert(&mut **tx, &[resolved.table_definition_id]).await?
    {
        // Retried by the caller, which then reads the table's needs afresh.
        return Err(crate::error::internal(
            "Insert isolation changed concurrently: SQLSTATE 40001",
        ));
    }
    let schema_id = resolved.schema_id;
    let storage_schema_name = resolved.schema_name.clone();
    let table_name = resolved.table_name.clone();

    reject_system_table_rows_by_name(&mut **tx, schema_id, &table_name).await?;

    let table_def = sqlx::query_as!(
        TableDefinitionDataRecord,
        r#"SELECT id, columns FROM table_definitions WHERE id = $1 AND deleted = FALSE"#,
        resolved.table_definition_id,
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(|e| crate::error::internal(format!("Table lookup error: {}", e)))?;
    let table_def = table_def
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-b654319287ec"))?;
    let lifecycle =
        crate::table_definition::lifecycle_policy::load_table_lifecycle_policy(&mut **tx, table_def.id)
            .await?;

    let stored_columns: Vec<ColumnDefinition> =
        serde_json::from_value(table_def.columns.clone())
            .map_err(|e| crate::error::internal(format!("Column parsing error: {}", e)))?;
    let column_mappings = load_table_column_mappings(&mut **tx, table_def.id, &stored_columns)
        .await
        .map_err(|e| crate::error::internal(format!("Column mapping lookup error: {}", e)))?;
    let value_bindings = crate::capabilities::registry()
        .value_bindings(&mut **tx, table_def.id)
        .await?;
    let mut column_names =
        crate::catalog::shared::row_data::ColumnNames::from_mappings(&column_mappings)?;
    value_bindings.add_input_names(&mut column_names)?;
    let mut duplicate_terms = None;
    let mut restore_terms = None;
    let mut rate_review = None;
    let mut inherited_instants = std::collections::HashSet::new();
    let mut duplicate_review = None;
    let mut script_modes = HashMap::new();
    let mut import_links = None;
    let mut reference_match = common::proto::kompress::tables_data::ImportReferenceMatch::Key;
    let mut data = match input {
        IncomingRow::Import {
            data,
            links,
            reference_match: mode,
        } => {
            reference_match = mode;
            import_links = Some(links);
            data
        }
        IncomingRow::Public(data) => {
            let (values, modes) = super::script_overrides::write_cells(data, &column_names)?;
            script_modes = modes;
            values
        }
        IncomingRow::Duplicate { data, original, rates, review, stored_instants } => {
            inherited_instants = stored_instants;
            if original.is_some() && !rates.is_empty() {
                rate_review = Some(crate::column_types::conversion::RateReview {
                    duplicate: Some(rates), ..Default::default()
                });
            }
            duplicate_terms = original;
            duplicate_review = Some(review);
            data
        }
        IncomingRow::Restore { data, terms, snapshot } => {
            restore_terms = Some(terms);
            rate_review = Some(crate::column_types::conversion::RateReview {
                restore: Some(snapshot), ..Default::default()
            });
            data
        }
        IncomingRow::Physical(data) => data,
    };
    let import_assertions = if import_links.is_some() {
        if owns_transaction {
            return Err(crate::error::internal("Import requires a transaction"));
        }
        Some(
            super::link_projections::take_import_assertions(&mut *tx, table_def.id, &mut data)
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
        let storage = Storage::of(&col_def.field_type).ok_or_else(|| {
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
        columns.push((col_name, storage));
    }
    let column_types: HashMap<String, Storage> = columns.iter().cloned().collect();
    let validation_column_types = column_types
        .iter()
        .map(|(name, storage)| {
            let validation_type = logical_types
                .get(name)
                .and_then(|field_type| crate::capabilities::registry().validation_type(field_type))
                .unwrap_or(*storage);
            (name.clone(), validation_type)
        })
        .collect::<HashMap<_, _>>();
    let mut raw_temporal_values: Vec<(String, String, Option<String>)> = Vec::new();
    // Which column is a phone's country, or an IBAN's BBAN, is what the table
    // recorded when the columns were created -- so a renamed companion, or a
    // renamed parent, is still found.
    let companions = CompanionColumns::from_mappings(&column_mappings);
    super::link_projections::reject_user_writes(&mut **tx, table_def.id, &data).await?;
    let conversions =
        crate::column_types::conversion::load(&mut **tx, table_def.id, &column_mappings).await?;
    crate::column_types::conversion::prepare_modes(&column_mappings, &mut data, true, &column_names)?;
    crate::column_types::conversion::reject_user_writes(&column_mappings, &data, &column_names)?;
    enrich_phone_values(&mut data, &logical_types, &companions, phone_country, true)?;
    enrich_iban_values(&mut data, &logical_types, &companions)?;
    validate_credit_card_values(&mut data, &logical_types)?;
    validate_email_address_values(&mut data, &logical_types)?;
    validate_gtin_values(&mut data, &logical_types)?;
    crate::catalog::shared::option_aliases::resolve_option_alias_inputs(
        &mut **tx,
        table_def.id,
        &mut data,
    )
    .await?;
    validate_money_input(&data, &column_mappings)?;

    // A link is a user column, named by its alias like any other. A new row
    // is always live, so no system column may be written.
    let source = crate::catalog::shared::table_source::load(&mut **tx, table_def.id).await?;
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
            &mut **tx,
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

    if let Some(links) = import_links {
        links.resolve(&mut **tx, table_def.id, &mut data).await?;
    }

    // A link may arrive as the name its target displays rows under rather than
    // as that row's id. This runs after the account binding, which resolves its
    // own kind of name for the one link that has one, and before everything
    // else -- so the validations, the scripts, the version pin and the insert
    // all work in ids alone, unaware a name was ever given.
    crate::catalog::shared::link_paths::resolve_link_display_values(
        &mut **tx,
        table_def.id,
        &stored_columns,
        &mut data,
        link_display_cache,
    )
    .await?;
    let validations = load_runtime_validations(&mut **tx, table_def.id).await?;

    let currency_sources = crate::column_types::row_currency::CurrencySources::load(
        &mut **tx, table_def.id, &column_mappings,
    ).await?;

    crate::column_types::row_currency::settle_row_currencies(
        &mut *tx,
        table_def.id,
        &qualified_table,
        &column_mappings,
        &mut data,
        None,
    )
    .await?;

    let user_columns: Vec<&String> = columns.iter().map(|(name, _)| name).collect();
    for key in data.keys() {
        if !user_columns.contains(&&key.to_string()) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-9d4241e07afd",
                &[("v0", format!("{}", key))],
            ));
        }
    }

    crate::modules::company_directory::check_company_sources(
        &mut *tx, table_def.id, schema_id, &logical_types, &companions, &data, None,
    ).await?;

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
    let mut link_writes =
        super::link_projections::resolve_writes(&mut *tx, table_def.id, &data, None).await?;
    if let Some(plan) = restore_terms {
        plan.prepare(&mut link_writes, &data, &data)?;
    }
    // Only server-side planners can supply original terms.
    // Calculated links must not refresh unrelated pins on a later pass.
    if let Some((_, terms)) = &duplicate_terms {
        terms.apply(&data, &mut link_writes);
    }
    let duplicate_inputs = duplicate_review.as_ref().map(|_| data.clone());
    let mut link_version_writes = link_writes.versions;
    let mut projection_writes = link_writes.projections;
    let overridable = super::link_projections::overridable_values(&mut **tx, table_def.id).await?;
    let mut copied_values = super::link_projections::settle_overrides(
        &overridable, &projection_writes, None, &mut data, &column_mappings,
    )?;
    if let Some(plan) = restore_terms {
        plan.settle(&mut data, None, &mut copied_values);
    }
    if let Some(inputs) = &duplicate_inputs {
        // Retained duplicate inputs contain the original stored overrides.
        // An equal current copy must not erase the user's manual decision.
        for value in &overridable {
            if let Some(manual) = inputs.get(&value.output).filter(|cell| !cell.is_empty()) {
                data.insert(value.output.clone(), manual.clone());
            }
        }
    }
    let copies_overridden = overridable.iter().any(|value| data.contains_key(&value.output));
    let derived_model = crate::table_script::derived::DerivedModel::load(&mut *tx, table_def.id).await?;
    let mut script_data = data.clone();
    for projection in &projection_writes {
        script_data.insert(projection.output_physical_name.clone(), projection.cell.clone());
    }
    script_data.extend(copied_values);
    if let Some(idempotency) = &idempotency {
        let reserved = sqlx::query!(
            r#"INSERT INTO table_data_post_idempotency
               (actor_id, idempotency_key, profile_name, table_name, request_hash)
               VALUES ($1, $2, $3, $4, $5)
               ON CONFLICT (actor_id, idempotency_key) DO NOTHING"#,
            idempotency.actor_id,
            idempotency.key,
            &profile_name,
            &table_name,
            &idempotency.request_hash,
        )
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to reserve idempotency key: {}", error))
        })?
        .rows_affected()
            == 1;

        if !reserved {
            let previous = sqlx::query!(
                r#"SELECT profile_name, table_name, request_hash, inserted_id, row_revision
                   FROM table_data_post_idempotency
                   WHERE actor_id = $1 AND idempotency_key = $2"#,
                idempotency.actor_id,
                idempotency.key,
            )
            .fetch_one(&mut **tx)
            .await
            .map_err(|error| {
                crate::error::internal(format!("Failed to read idempotent result: {}", error))
            })?;

            if previous.profile_name != profile_name
                || previous.table_name != table_name
                || previous.request_hash != idempotency.request_hash
            {
                return Err(crate::i18n::status(
                    tonic::Code::FailedPrecondition,
                    "server-d186595a99cf",
                ));
            }

            let (Some(inserted_id), Some(row_revision)) = (previous.inserted_id, previous.row_revision) else {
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
                script_overrides: super::script_overrides::warnings(
                    &mut **tx,
                    table_def.id,
                    inserted_id,
                )
                .await?,
            });
        }
    }
    let phase_start = Instant::now();
    let mut scripts = sqlx::query!(
        r#"SELECT script.id, target_column.physical_name AS target_column, script.script,
                  script.enforcement
           FROM table_scripts script
           JOIN table_definition_columns target_column
             ON target_column.table_definition_id = script.table_definitions_id
            AND target_column.physical_name = script.target_column
           WHERE script.table_definitions_id = $1"#,
        table_def.id,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(|e| crate::error::internal(format!("Failed to fetch scripts: {}", e)))?
    .into_iter()
    .map(|row| {
        Ok(ScriptValidationRecord {
            id: row.id,
            target_column: row.target_column,
            script: row.script,
            enforcement: ScriptEnforcement::try_from(row.enforcement).map_err(crate::error::internal)?,
        })
    })
    .collect::<Result<Vec<_>, Status>>()?;
    let script_fetch_ms = phase_start.elapsed().as_millis();
    super::script_overrides::validate_modes(&script_modes, &column_names, |name| {
        scripts.iter().any(|script| script.target_column == name && script.enforcement == ScriptEnforcement::Overridable)
    })?;

    let mut linked_inputs = crate::steel::snapshot::LinkedInputs::default();
    derived_model.check_presence(&mut *tx, table_def.id, &validations, &script_data, &mut linked_inputs).await?;
    let order = derived_model.ordered_outputs()?;
    scripts.sort_by_key(|script| order.iter().position(|output| output == &script.target_column));
    let mut ledger_effects_by_script = Vec::new();
    let mut script_overrides = Vec::new();
    let mut script_execution_ms = 0;
    let mut script_context_ms = 0;
    let mut script_engine_ms = 0;
    for script_record in scripts {
        let script_id = script_record.id;
        let target_column = script_record.target_column;
        let target_label = column_names.alias(&target_column)?;
        let target_storage = *column_types.get(&target_column).ok_or_else(|| {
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
        let user_value = match script_data.get(&target_column) {
            // A duplicate or restore includes a script target only for a manual override.
            // An explicit empty cell there is distinct from a request to recalculate.
            Some(value)
                if value.is_empty()
                    && computed == ComputedValues::Server
                    && duplicate_review.is_none()
                    && restore_terms.is_none()
                    && !script_modes.contains_key(&target_column)
                    && !script_record.enforcement.is_strict() =>
            {
                None
            }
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

        let decision = derived_model.decision(&mut *tx, table_def.id, &target_column, &script_data, &mut linked_inputs).await?;
        let expected_value = if decision == common::steel::presence::DerivationDecision::Empty
        {
            ledger_effects_by_script.push((script_id, Default::default()));
            Cell::Empty
        } else {
            // Execute script to calculate expected value
            let phase_start = Instant::now();
            let script_context = crate::steel::snapshot::prepare_script_context(
                &mut *tx,
                script_record.id,
                &storage_schema_name,
                &table_name,
                None,
                &script_data,
                &mut linked_inputs,
            )
            .await?;
            let context_elapsed_ms = phase_start.elapsed().as_millis();
            script_context_ms += context_elapsed_ms;
            let script_engine_started = Instant::now();
            let script_result = execution::execute_script_with_reused_engine(
                script_record.script.clone(),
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

            let (mut script_output, effects) = script_result.into_values_and_ledger_effects();
            ledger_effects_by_script.push((script_id, effects));

            request_value(
                target_storage,
                target_mapping,
                script_output
                    .pop()
                    .ok_or_else(|| crate::error::internal("Script returned no values"))?,
            )?
        };

        let Some(user_value) = user_value else {
            data.insert(target_column.clone(), expected_value.clone());
            script_data.insert(target_column.clone(), expected_value);
            super::link_projections::refresh_calculated_link(
                &mut *tx, table_def.id, &derived_model, &target_column, &mut script_data,
                duplicate_inputs.as_ref(), &HashMap::new(), &mut link_version_writes, &mut projection_writes,
            ).await?;
            continue;
        };
        let matches = values_match(
            &user_value,
            &expected_value,
            target_mapping,
            ComparedValueSource::Request,
        )?;
        // Duplicated and restored rows only supply manual inputs. A formula
        // giving the same result today does not make the value automatic.
        let manual = match script_modes.get(&target_column) {
            Some(ScriptWrite::Manual) => true,
            Some(ScriptWrite::Reset) => false,
            None => !matches || restore_terms.is_some() || duplicate_review.is_some(),
        };
        if manual && script_record.enforcement == ScriptEnforcement::Overridable {
            // The row keeps the submitted value, and later scripts read it.
            script_overrides.push(super::script_overrides::ScriptOverride::new(
                &target_column,
                &expected_value,
                &user_value,
            ));
            script_data.insert(target_column.clone(), user_value.clone());
            data.insert(target_column.clone(), user_value);
            super::link_projections::refresh_calculated_link(
                &mut *tx, table_def.id, &derived_model, &target_column, &mut script_data,
                duplicate_inputs.as_ref(), &HashMap::new(), &mut link_version_writes, &mut projection_writes,
            ).await?;
            continue;
        }
        if !matches {
            let (script, script_inputs) = crate::steel::snapshot::import_script_details(
                &mut *tx, script_record.id, &script_record.script, &storage_schema_name,
                &table_name, None, &script_data, decision, &mut linked_inputs,
            ).await;
            return Err(common::grpc_error::with_import_row_problem(computed_value_mismatch_status(
                "server-detail-03b9bf6b9b80",
                &[
                    ("v0", format!("{}", target_label)),
                    ("v1", format!("{}", expected_value)),
                    ("v2", format!("{}", user_value)),
                ],
            ), &common::proto::kompress::tables_data::ImportRowProblem {
                title: crate::i18n::text_args("server-import-calculated-mismatch", &[]),
                column: target_label.to_owned(),
                received: Some(user_value.to_string()),
                database: crate::i18n::text_args("server-import-calculated-database", &[("column", target_label.to_owned()), ("value", expected_value.to_string())]),
                help: crate::i18n::text_args("server-import-calculated-help", &[("column", target_label.to_owned())]),
                script,
                script_inputs,
                ..Default::default()
            }));
        }
        script_data.insert(target_column.clone(), expected_value.clone());
        data.insert(target_column.clone(), expected_value);
        super::link_projections::refresh_calculated_link(
            &mut *tx, table_def.id, &derived_model, &target_column, &mut script_data,
            duplicate_inputs.as_ref(), &HashMap::new(), &mut link_version_writes, &mut projection_writes,
        ).await?;
    }
    if let Some(assertions) = import_assertions {
        super::link_projections::verify_import_assertions(&mut *tx, &projection_writes, assertions).await?;
    }
    // Both passes use the calculated row, including script outputs and the
    // selected COPIED terms. Omitted posting branches stop before insertion.
    let ledger_postings = crate::ledgers::posting::load(&mut **tx, table_def.id).await?;
    if let Some(review) = duplicate_review {
        let declared = crate::ledgers::posting::effects(&script_data, &ledger_postings)?;
        let effects = ledger_effects_by_script.iter().map(|(_, effects)| effects)
            .chain(std::iter::once(&declared));
        if review.inspect(tx, table_def.id, &script_data, effects).await? {
            return Ok(PostTableDataResponse::default());
        }
    }
    validate_post_input(&validations, &validation_column_types, &script_data)?;

    crate::column_types::row_currency::hold_locked_sources(
        &mut *tx,
        table_def.id,
        &column_mappings,
        &data,
        None,
    )
    .await?;

    // Build parameterized INSERT query with type-safe parameter binding
    let mut params = PgArguments::default();
    let mut columns_list = Vec::new();
    let mut placeholders = Vec::new();
    let mut param_idx = 1;

    crate::modules::company_directory::check_company_sources(
        &mut *tx, table_def.id, schema_id, &logical_types, &companions, &data, None,
    ).await?;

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
    let owners = crate::tables_data::row_locks::guard_write_owners(
        &mut *tx, table_def.id, &lifecycle, None, &data,
    )
    .await?;

    let owner_version = super::link_positions::owner_version(
        tx, table_def.id, lifecycle.owner_link_column.as_deref(), owners.as_ref(), &data, None,
    ).await?;
    if let Some(owners) = owners {
        super::owned_history::before_change(
            tx, &owners, selected_by_user_id.unwrap_or_else(uuid::Uuid::nil),
        ).await?;
    }

    for (col, cell) in data.into_inner() {
        let column_label = column_names.alias(&col)?;
        let sql_column_name = col.as_str();
        let storage = columns
            .iter()
            .find(|(name, _)| name == &col)
            .map(|(_, storage)| *storage)
            .ok_or_else(|| {
                crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-b201b9e8514a",
                    &[("v0", format!("{}", column_label))],
                )
            })?;

        let column = BoundColumn {
            label: column_label,
            storage,
            mapping: money_mappings.get(col.as_str()).copied(),
        };
        let zone = if inherited_instants.contains(&col) { "UTC" } else { user_timezone };
        if let Some((raw_value, source_timezone)) =
            bind_cell(&mut params, cell, &column, zone)?
        {
            raw_temporal_values.push((sql_column_name.to_string(), raw_value, source_timezone));
        }

        columns_list.push(format!("\"{}\"", sql_column_name));
        placeholders.push(source.write_parameter(sql_column_name, param_idx));
        param_idx += 1;
    }

    let writes_links = !link_version_writes.is_empty();
    for (version_column, version) in link_version_writes {
        params.add(version).map_err(|e| {
            crate::error::internal(format!("Failed to add link version parameter: {}", e))
        })?;
        columns_list.push(format!("\"{}\"", version_column));
        placeholders.push(super::link_positions::version_parameter(
            owner_version.as_ref(), &version_column, version, param_idx,
        ));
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
        "INSERT INTO {} ({}) VALUES ({}) RETURNING id, row_revision",
        physical_table,
        columns_list.join(", "),
        placeholders.join(", ")
    );

    let phase_start = Instant::now();
    let result = sqlx::query_as_with::<_, (i64, i64), _>(sqlx::AssertSqlSafe(sql), params)
        .fetch_one(&mut **tx)
        .await;
    let insert_ms = phase_start.elapsed().as_millis();

    let (inserted_id, source_row_revision) = match result {
        Ok(id) => id,
        Err(e) => {
            if let Some(status) = dangling_link_status(&e, &column_mappings) {
                return Err(status);
            }
            if let Some(status) = duplicate_value_status(&e, &table_name, &column_mappings) {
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
                        return Err(row_id_conflict_status(
                            "server-detail-d7b22c6a8dad",
                            &[("v0", format!("{}", table_name))],
                        ));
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

    if writes_links {
        super::link_positions::after_write(tx, table_def.id, &source, inserted_id, None).await?;
        if let Some((original_id, _)) = duplicate_terms {
            super::link_positions::copy_unchanged(tx, table_def.id, original_id, 0, inserted_id).await?;
        }
    }

    if let Some(plan) = restore_terms {
        plan.save(tx, table_def.id, inserted_id).await?;
    }
    for entry in &script_overrides {
        super::script_overrides::upsert(&mut **tx, table_def.id, inserted_id, entry).await?;
    }
    let script_overrides = if script_overrides.is_empty() && !copies_overridden {
        Vec::new()
    } else {
        super::script_overrides::warnings(&mut **tx, table_def.id, inserted_id).await?
    };

    let quantity_reconciliation_started = Instant::now();
    #[cfg(feature = "custom_eshop")]
    let stock = crate::modules::eshop::StockTarget::lock(&mut **tx, capability_values).await?;
    let mut touched_ledger_targets = std::collections::BTreeSet::new();
    for (script_id, effects) in ledger_effects_by_script {
        let origin = crate::ledgers::ContributionOrigin::Script(script_id);
        crate::ledgers::numeric::reconcile_effects(
            &mut *tx,
            &profile_name,
            table_def.id,
            inserted_id,
            source_row_revision,
            origin,
            &script_data,
            &effects.quantity,
            &mut touched_ledger_targets,
        )
        .await?;
        crate::ledgers::boolean::reconcile_effects(
            &mut *tx,
            &profile_name,
            table_def.id,
            inserted_id,
            origin,
            &script_data,
            &effects.boolean,
            &mut touched_ledger_targets,
        )
        .await?;
        crate::ledgers::enumeration::reconcile_effects(
            &mut *tx,
            &profile_name,
            table_def.id,
            inserted_id,
            origin,
            &script_data,
            &effects.enumeration,
            &mut touched_ledger_targets,
        )
        .await?;
    }
    crate::ledgers::posting::reconcile(
        &mut *tx,
        &profile_name,
        table_def.id,
        inserted_id,
        source_row_revision,
        &script_data,
        &ledger_postings,
        &mut touched_ledger_targets,
    )
    .await?;
    if restore_terms.is_some() && !touched_ledger_targets.is_empty() {
        return Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-row-restore-ledger"));
    }
    crate::ledgers::refresh::recompute_targets(&mut *tx, &profile_name, &touched_ledger_targets)
        .await?;
    #[cfg(feature = "custom_eshop")]
    if let Some(stock) = stock {
        stock.finish(&mut **tx, &touched_ledger_targets).await?;
    }
    let quantity_reconciliation_ms = quantity_reconciliation_started.elapsed().as_millis();

    for (physical_column, raw_value, source_timezone) in raw_temporal_values {
        sqlx::query!(
            r#"INSERT INTO table_temporal_raw_values
               (table_definition_id, row_id, physical_column, raw_value, source_timezone)
               VALUES ($1, $2, $3, $4, $5)"#,
            table_def.id,
            inserted_id,
            physical_column,
            raw_value,
            source_timezone,
        )
        .execute(&mut **tx)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to store raw temporal value: {}", error))
        })?;
    }

    let save_context = crate::column_types::conversion::SaveContext {
        profile_name: &profile_name,
        table_definition_id: table_def.id,
        source: &source,
        names: &column_names,
        record_id: inserted_id,
        actor: selected_by_user_id,
    };
    let plan = crate::column_types::conversion::plan_settlement(
        &mut *tx,
        &conversions,
        &currency_sources,
        &save_context,
        None,
        rate_review.as_ref(),
    )
    .await?;
    super::rate_cascade::guard_calculations(
        &derived_model, &ledger_postings, &column_names, plan.changed_columns(),
    )?;
    crate::column_types::conversion::apply_settlement(&mut *tx, plan, &save_context).await?;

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
        let updated = sqlx::query!(
            r#"UPDATE table_data_post_idempotency
               SET inserted_id = $2, row_revision = $3
               WHERE actor_id = $4 AND idempotency_key = $1"#,
            idempotency.key,
            inserted_id,
            row_revision,
            idempotency.actor_id,
        )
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
        tx.commit().await.map_err(crate::error::database_with("Failed to commit data transaction"))?;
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
        script_overrides,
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
    use crate::capabilities::{ModuleRowOptions, RowOptions};

    #[test]
    fn idempotency_includes_domain_options_and_ignores_input_map_order() {
        let value = |text: &str| common::proto::kompress::common::CellValue {
            kind: Some(Kind::Text(text.to_string())),
        };
        let mut request = PostTableDataRequest {
            profile_name: "books".to_string(),
            table_name: "entries".to_string(),
            data: HashMap::from([("a".to_string(), value("1")), ("b".to_string(), value("2"))]),
        };
        let first = RowOptions::new(ModuleRowOptions::default(), b"first-choice".to_vec());
        let second = RowOptions::new(ModuleRowOptions::default(), b"second-choice".to_vec());
        let hash = post_request_hash(&request, Some(&first));
        assert_ne!(hash, post_request_hash(&request, Some(&second)));
        assert_ne!(hash, post_request_hash(&request, None));
        request.data =
            HashMap::from([("b".to_string(), value("2")), ("a".to_string(), value("1"))]);
        assert_eq!(hash, post_request_hash(&request, Some(&first.clone())));
        // The same digits as a number are a different request.
        request.data.insert(
            "a".to_string(),
            common::proto::kompress::common::CellValue {
                kind: Some(Kind::Integer(1)),
            },
        );
        assert_ne!(hash, post_request_hash(&request, Some(&first)));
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
    insert: TransactionalInsert<'_>,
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
        None,
    ));
}
