// src/tables_data/operations/post_table_data.rs

use common::proto::kompress::common::CellWrite;
use common::proto::kompress::tables_data::{PostTableDataRequest, PostTableDataResponse};
use prost::Message;
use sha2::{Digest, Sha256};
use sqlx::{Connection, PgPool, Postgres, Transaction};
use std::collections::HashMap;
use std::time::Instant;
use tonic::Status;
use uuid::Uuid;

use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::link_paths::LinkDisplayCache;
use crate::catalog::shared::system_table::reject_system_table_rows_by_name;
use crate::search::{IndexCommand, IndexCommandData, notify_indexer};
use tokio::sync::mpsc;
use tracing::warn;

use super::computed_value::ComputedValues;
use super::value_overrides::OverrideWrite;
use super::write_pipeline::{WriteSchema, WriteTarget};
use super::{
    TRANSACTION_MAX_ATTEMPTS, is_retryable_transaction_failure, wait_before_transaction_retry,
};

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
/// Mapped invoice lines also participate in the owner's type change check.
/// Also checks whether rows of any of `table_definition_ids` feed a script's related
/// aggregate: as the scripted table, the aggregated table or a table on the
/// aggregate's path. Such writes run SERIALIZABLE, so that concurrent writes
/// cannot each validate an aggregate that misses the other's row. So do rows
/// whose scripts can read through a LOOKUP: a concurrent change of the row they
/// read has to find them. So do rows that post into a ledger column other rows
/// read: a reader added meanwhile has to see the new balance.
///
/// A path names its tables, not their ids, so a same-named table of another
/// profile matches too; that only costs it the stricter isolation.
pub(crate) async fn requires_serializable_insert(
    connection: &mut sqlx::PgConnection,
    table_definition_ids: &[i64],
) -> Result<bool, Status> {
    let (required, invoice_candidate, posted) = sqlx::query_as::<_, (bool, bool, Vec<i64>)>(
        r#"SELECT EXISTS (
               SELECT 1 FROM table_definitions WHERE id = ANY($1)
                 AND lifecycle_policy->>'owner_link_column' IS NOT NULL
           ) OR EXISTS (
               SELECT 1 FROM table_definition_links link
               JOIN table_scripts script ON script.table_definitions_id = link.source_table_id
               WHERE link.source_table_id = ANY($1) AND link.mode = $3
           ) OR EXISTS (
               SELECT 1 FROM script_dependencies dependency
               JOIN table_definitions written ON written.id = ANY($1)
               WHERE dependency.dependency_type = 'related_aggregate'
                 AND (dependency.source_table_id = written.id
                      OR dependency.target_table_id = written.id
                      OR EXISTS (SELECT 1 FROM jsonb_array_elements(dependency.context_info -> 'path') hop
                                 WHERE written.table_name IN (hop ->> 'from_table', hop ->> 'to_table', hop ->> 'fk_source_table')))
           ), EXISTS (
               SELECT 1 FROM table_definitions written
               JOIN schemas s ON s.id = written.schema_id
               JOIN profile_modules p ON p.scope_name = s.name
               WHERE written.id = ANY($1) AND p.module_id = ANY($2::TEXT[])
                 AND EXISTS (SELECT 1 FROM table_definition_links WHERE source_table_id = written.id)
               GROUP BY written.id HAVING count(*) = cardinality($2)
           ), ARRAY(
               SELECT target.table_definition_id FROM table_definition_ledger_postings posting
               JOIN table_definition_columns source ON source.id = posting.source_column_id
               JOIN table_definition_columns target ON target.id = posting.target_column_id
               WHERE source.table_definition_id = ANY($1)
               UNION
               SELECT target_table_id FROM script_dependencies
               WHERE dependency_type = 'quantity_effect' AND source_table_id = ANY($1)
           )"#,
    )
    .bind(table_definition_ids)
    .bind(&crate::modules::einvoicing::POSTING_MODULES[..])
    .bind(common::proto::kompress::table_definition::LinkMode::Lookup as i16)
    .fetch_one(&mut *connection)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to determine insert isolation: {error}"))
    })?;
    if required {
        return Ok(true);
    }
    if !posted.is_empty() {
        let mut tx = connection.begin().await.map_err(crate::error::internal)?;
        let followed = super::live_results::postings_are_followed(&mut tx, &posted).await?;
        tx.rollback().await.map_err(crate::error::internal)?;
        if followed {
            return Ok(true);
        }
    }
    if !invoice_candidate {
        return Ok(false);
    }
    crate::modules::einvoicing::inserts_invoice_lines(connection, table_definition_ids).await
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
        // A single write contains no maps. Its encoding includes both the
        // operation and the typed payload, including an explicit manual empty.
        hash_bytes(&mut hasher, &value.encode_to_vec());
    }

    hasher.finalize().to_vec()
}

pub(crate) enum IncomingRow<'a> {
    /// A client request keyed by public column names.
    Public(HashMap<String, CellWrite>),
    /// A staged import row, whose matched link columns are looked up in the
    /// linked records.
    Import {
        data: crate::catalog::shared::row_data::PhysicalRow<CellWrite>,
        links: crate::tables_data::import::link_matching::ImportRowLinks<'a>,
        reference_match: common::proto::kompress::tables_data::ImportReferenceMatch,
    },
    /// Editable data and trusted COPIED values read by the duplication planner.
    Duplicate {
        data: crate::catalog::shared::row_data::PhysicalRow<Cell>,
        modes: HashMap<String, OverrideWrite>,
        stored_instants: std::collections::HashSet<String>,
        original: Option<(i64, super::record_duplicate::OriginalTerms)>,
        review: super::record_duplicate::LedgerReview<'a>,
    },
    /// Recreate an explicitly selected missing item. All inputs and copied
    /// terms are read from the verified historical row by the restore planner.
    Restore {
        data: crate::catalog::shared::row_data::PhysicalRow<Cell>,
        modes: HashMap<String, OverrideWrite>,
        terms: &'a super::copied_fields::Plan,
    },
    /// Module mappings explicitly supply their inputs. Any mapped overridable
    /// value is manual, and unmapped outputs are computed by the server.
    MappedInputs(crate::catalog::shared::row_data::PhysicalRow<Cell>),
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
                let mut connection = db_pool.acquire().await.map_err(crate::error::internal)?;
                requires_serializable_insert(&mut connection, &[resolved.table_definition_id]).await?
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
    let table_name = resolved.table_name.clone();

    reject_system_table_rows_by_name(&mut **tx, schema_id, &table_name).await?;

    let table_def = WriteSchema::load(tx, &resolved).await?;
    let mut duplicate_terms = None;
    let mut restore_terms = None;
    let mut inherited_instants = std::collections::HashSet::new();
    let mut duplicate_review = None;
    let mut import_links = None;
    let mut reference_match = common::proto::kompress::tables_data::ImportReferenceMatch::Key;
    let mut parsed = match input {
        IncomingRow::Import { data, links, reference_match: mode } => {
            reference_match = mode;
            import_links = Some(links);
            table_def.parse(super::value_overrides::physical_write_cells(data, &table_def.names)?)?
        }
        IncomingRow::Public(data) => {
            table_def.parse(super::value_overrides::write_cells(data, &table_def.names)?)?
        }
        IncomingRow::Duplicate { data, modes, original, review, stored_instants } => {
            inherited_instants = stored_instants;
            duplicate_terms = original;
            duplicate_review = Some(review);
            table_def.parse((data, modes))?
        }
        IncomingRow::Restore { data, modes, terms } => {
            restore_terms = Some(terms);
            table_def.parse((data, modes))?
        }
        IncomingRow::MappedInputs(data) => table_def.mapped_inputs(data)?,
    };
    let mut import_assertions = if import_links.is_some() {
        if owns_transaction {
            return Err(crate::error::internal("Import requires a transaction"));
        }
        Some(
            super::link_projections::take_import_assertions(&mut *tx, table_def.id, &mut parsed.data)
                .await?,
        )
    } else {
        None
    };
    parsed.normalize(tx, true, phone_country).await?;
    let qualified_table = table_def.source.read_sql();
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
                columns: &table_def.columns,
                names: &table_def.names,
                data: &mut parsed.data,
                options: capability_values,
            },
        )
        .await?;

    if let Some(links) = import_links {
        links.resolve(&mut **tx, table_def.id, &mut parsed.data).await?;
    }

    // A link may arrive as the name its target displays rows under rather than
    // as that row's id. This runs after the account binding, which resolves its
    // own kind of name for the one link that has one, and before everything
    // else -- so the validations, the scripts, the version pin and the insert
    // all work in ids alone, unaware a name was ever given.
    crate::catalog::shared::link_paths::resolve_link_display_values(
        &mut **tx,
        table_def.id,
        &table_def.columns,
        &mut parsed.data,
        link_display_cache,
    )
    .await?;

    crate::column_types::row_currency::settle_row_currencies(
        &mut *tx,
        table_def.id,
        &qualified_table,
        &table_def.mappings,
        &mut parsed.data,
        None,
    )
    .await?;

    parsed.require_known_columns()?;

    crate::modules::company_directory::check_company_sources(
        &mut *tx, table_def.id, schema_id, &table_def.logical_types, &table_def.companions, &parsed.data, None,
    ).await?;

    let capability_state = crate::capabilities::registry()
        .prepare_write(
            &mut *tx,
            &mut crate::capabilities::RowInput {
                reference_match,
                table: capability_table,
                mutation: crate::capabilities::RowMutation::Insert,
                columns: &table_def.columns,
                names: &table_def.names,
                data: &mut parsed.data,
                options: capability_values,
            },
        )
        .await?;
    let accepted = super::link_projections::extract_accepted_versions(&mut parsed.data, &table_def.columns)?;
    let target = if duplicate_review.is_some() {
        WriteTarget::Duplicate(duplicate_terms.as_ref())
    } else {
        WriteTarget::Insert
    };
    let resolved_row = parsed.resolve(tx, target, &accepted, restore_terms).await?;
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
                value_overrides: super::value_overrides::warnings(
                    &mut **tx,
                    table_def.id,
                    inserted_id,
                )
                .await?,
            });
        }
    }
    let evaluated = resolved_row.evaluate(tx, computed).await?;
    let timings = evaluated.timings;
    if !table_def.needs_settlement() {
        if let Some(assertions) = import_assertions.take() {
            evaluated.verify_import_assertions(tx, assertions).await?;
        }
        if let Some(review) = duplicate_review.take()
            && evaluated.review_duplicate(tx, review).await?
        {
            return Ok(PostTableDataResponse::default());
        }
    } else if duplicate_review.is_some() {
        // Review postings only after their inputs settle. An omitted child
        // must leave neither its row nor any of its effects.
        sqlx::query("SAVEPOINT duplicate_settlement")
            .execute(&mut **tx).await.map_err(crate::error::internal)?;
    }
    let (validated, owners) = evaluated.validate(
        tx, capability_table, selected_by_user_id, capability_values,
    ).await?;
    if let Some(owners) = owners {
        super::owned_history::before_change(
            tx, &owners, selected_by_user_id.unwrap_or_else(uuid::Uuid::nil),
        ).await?;
    }

    let bound = validated.bind(user_timezone, Some(&inherited_instants))?;
    let phase_start = Instant::now();
    let mut stored = bound.persist(tx, &capability_state).await?;
    let insert_ms = phase_start.elapsed().as_millis();
    let inserted_id = stored.id;
    if stored.writes_links() {
        super::link_positions::after_write(tx, table_def.id, &table_def.source, inserted_id, None).await?;
        if let Some((original_id, _)) = &duplicate_terms {
            super::link_positions::copy_unchanged(tx, table_def.id, *original_id, 0, inserted_id).await?;
        }
    }

    if let Some(plan) = restore_terms {
        plan.save(tx, table_def.id, inserted_id).await?;
    }

    #[cfg(feature = "custom_eshop")]
    let stock = crate::modules::eshop::StockTarget::lock(&mut **tx, capability_values).await?;
    stored.save_temporal_inputs(tx).await?;
    let quantity_reconciliation_started = Instant::now();
    let (mut touched_ledger_targets, _) = stored.settle_and_follow(
        tx, super::live_results::Change::whole(table_def.id, inserted_id),
        capability_table, selected_by_user_id, capability_values, &[], None, true,
    ).await?;
    if let Some(assertions) = import_assertions {
        stored.verify_import_assertions(tx, assertions).await?;
    }
    if let Some(review) = duplicate_review {
        let omit = stored.review_duplicate(tx, review).await?;
        if omit {
            sqlx::query("ROLLBACK TO SAVEPOINT duplicate_settlement")
                .execute(&mut **tx).await.map_err(crate::error::internal)?;
        }
        sqlx::query("RELEASE SAVEPOINT duplicate_settlement")
            .execute(&mut **tx).await.map_err(crate::error::internal)?;
        if omit {
            return Ok(PostTableDataResponse::default());
        }
    }
    let row_revision = stored.revision(tx).await?;
    let capability_output = super::live_results::after_write(
        tx,
        &crate::capabilities::RowContext {
            table: capability_table,
            mutation: crate::capabilities::RowMutation::Insert,
            result_refresh: false,
            record_id: Some(inserted_id),
            revision: row_revision,
            actor_id: selected_by_user_id,
            previous: None,
            changes: None,
            options: capability_values,
        },
        &mut touched_ledger_targets,
    )
    .await?;

    if restore_terms.is_some() && !touched_ledger_targets.is_empty() {
        return Err(crate::i18n::status(tonic::Code::FailedPrecondition, "server-row-restore-ledger"));
    }
    #[cfg(feature = "custom_eshop")]
    if let Some(stock) = stock {
        stock.finish(&mut **tx, &touched_ledger_targets).await?;
    }
    let quantity_reconciliation_ms = quantity_reconciliation_started.elapsed().as_millis();

    let committed = stored.finish(tx, &profile_name).await?;
    let row_revision = committed.revision;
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
            script_fetch_ms = table_def.script_fetch_ms,
            script_execution_ms = timings.execution_ms,
            script_context_ms = timings.context_ms,
            script_engine_ms = timings.engine_ms,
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
        inserted_id: committed.id,
        row_revision,
        module_records: Vec::new(),
        value_overrides: committed.value_overrides,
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
    use common::proto::kompress::common::{CellValue, cell_value::Kind};

    #[test]
    fn idempotency_includes_domain_options_and_ignores_input_map_order() {
        let value = |text: &str| CellWrite::from(CellValue {
            kind: Some(Kind::Text(text.to_string())),
        });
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
            CellValue { kind: Some(Kind::Integer(1)) }.into(),
        );
        assert_ne!(hash, post_request_hash(&request, Some(&first)));
        request.data.insert("a".into(), CellWrite::manual(CellValue { kind: Some(Kind::Text("1".into())) }));
        assert_ne!(hash, post_request_hash(&request, Some(&first)));
        request.data.insert("a".into(), CellWrite::automatic());
        let automatic = post_request_hash(&request, Some(&first));
        request.data.insert("a".into(), CellWrite::manual(CellValue { kind: Some(Kind::Empty(Default::default())) }));
        assert_ne!(automatic, post_request_hash(&request, Some(&first)));
        request.data.remove("a");
        assert_ne!(automatic, post_request_hash(&request, Some(&first)));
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
