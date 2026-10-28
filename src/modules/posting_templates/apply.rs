use std::collections::HashMap;

use common::proto::komp_ac::posting_templates as api;
use prost::Message;
use sha2::{Digest, Sha256};
use sqlx::{PgConnection, Postgres, Row, Transaction};
use tokio::sync::mpsc;
use tonic::{Code, Status};
use uuid::Uuid;

use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::row_data::PhysicalRow;
use crate::column_types::money::money_to_proto;
use crate::db::DatabaseContext;
use crate::modules::accounting::posting::AccountSide;
use crate::search::{BulkIndexCommandData, IndexCommand, notify_indexer};
use crate::tables_data::operations::computed_value::ComputedValues;
use crate::tables_data::operations::link_display::LinkDisplayCache;
use crate::tables_data::operations::post_table_data::{
    IncomingRow, TransactionalInsert, insert_row_in_transaction,
};
use crate::tables_data::retry::{
    TRANSACTION_MAX_ATTEMPTS, is_retryable_transaction_failure, wait_before_transaction_retry,
};

use super::evaluate::{Filled, Generated, generate};
use super::model::{Template, side_to_proto};
use super::{ID, storage};

/// Who applies a template, with the preferences the generated rows are
/// written under.
pub(super) struct Writer {
    pub actor: Uuid,
    pub idempotency_key: Uuid,
    pub timezone: String,
    pub phone_country: Option<String>,
}

/// The template's target table, for authorizing a request before it runs.
pub(super) async fn target_table_name(
    db: &DatabaseContext,
    profile_name: &str,
    template_id: i64,
) -> Result<String, Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let (_, template) = active_template(&mut tx, profile_name, template_id).await?;
    tx.rollback().await.map_err(crate::error::internal)?;
    Ok(template.target.name)
}

pub(super) async fn describe(
    db: &DatabaseContext,
    request: api::DescribePostingTemplateRequest,
) -> Result<api::PostingTemplateDescription, Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let (_, template) =
        active_template(&mut tx, &request.profile_name, request.template_id).await?;
    tx.rollback().await.map_err(crate::error::internal)?;
    Ok(api::PostingTemplateDescription {
        template_id: template.id,
        template_version: template.version,
        name: template.name.clone(),
        table_id: template.target.id,
        table_name: template.target.name.clone(),
        currency: template.target.currency.clone(),
        inputs: template
            .inputs
            .iter()
            .map(|input| api::PostingTemplateInput {
                key: input.key.as_str().to_string(),
                label: input.label.clone(),
                kind: input.kind.to_proto() as i32,
                required: input.required,
                target_column_id: input.target_column.as_ref().map(|column| column.id),
                target_column_name: input
                    .target_column
                    .as_ref()
                    .map(|column| column.public_name.clone()),
                linked_table_id: input
                    .target_column
                    .as_ref()
                    .and_then(|column| column.linked_table),
            })
            .collect(),
    })
}

pub(super) async fn preview(
    db: &DatabaseContext,
    request: api::ApplyPostingTemplateRequest,
) -> Result<api::PostingTemplatePreview, Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let (_, template) =
        active_template(&mut tx, &request.profile_name, request.template_id).await?;
    tx.rollback().await.map_err(crate::error::internal)?;
    let filled = Filled::parse(&template, &request.document, &request.date, &request.inputs)?;
    let generated = generate(&template, &filled).await?;
    require_chart_accounts(db, &request.profile_name, &template, &generated).await?;
    Ok(preview_proto(&template, &generated))
}

/// Applying resolves every account when it inserts the rows. The preview does
/// the same, so an account outside the chart is reported before anyone applies.
async fn require_chart_accounts(
    db: &DatabaseContext,
    profile_name: &str,
    template: &Template,
    generated: &Generated,
) -> Result<(), Status> {
    let currency =
        crate::modules::accounting::accounting_reference_currency(db, template.target.id)
            .await?
            .ok_or_else(|| crate::error::internal("Accounting table has no account currency"))?;
    for row in &generated.rows {
        crate::modules::accounting::resolve_external_account_id(
            db,
            profile_name,
            &row.line.account().as_external(),
            &currency,
        )
        .await?;
    }
    Ok(())
}

pub(super) async fn apply(
    db: &DatabaseContext,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    writer: &Writer,
    request: api::ApplyPostingTemplateRequest,
) -> Result<api::ApplyPostingTemplateResponse, Status> {
    for attempt in 1..=TRANSACTION_MAX_ATTEMPTS {
        match apply_attempt(db, indexer_tx, writer, &request).await {
            Err(status)
                if attempt < TRANSACTION_MAX_ATTEMPTS
                    && is_retryable_transaction_failure(&status) =>
            {
                wait_before_transaction_retry(attempt).await;
            }
            result => return result,
        }
    }
    Err(crate::error::internal(
        "Posting template transaction retry loop exhausted",
    ))
}

async fn apply_attempt(
    db: &DatabaseContext,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    writer: &Writer,
    request: &api::ApplyPostingTemplateRequest,
) -> Result<api::ApplyPostingTemplateResponse, Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let schema_id = crate::catalog::shared::table_resolution::require_data_scope(
        &mut *tx,
        &request.profile_name,
    )
    .await?;
    // A retry returns what the first request booked, even if the template
    // has changed since.
    if let Some(response) = replay(&mut tx, schema_id, writer, request).await? {
        tx.rollback().await.map_err(crate::error::internal)?;
        return Ok(response);
    }
    let (_, template) =
        active_template(&mut tx, &request.profile_name, request.template_id).await?;
    let Some(application_id) =
        reserve(&mut tx, schema_id, &template, writer, request_hash(request)).await?
    else {
        // The same key was committed concurrently.
        let response = replay(&mut tx, schema_id, writer, request)
            .await?
            .ok_or_else(|| crate::error::internal("Posting template application vanished"))?;
        tx.rollback().await.map_err(crate::error::internal)?;
        return Ok(response);
    };

    let filled = Filled::parse(&template, &request.document, &request.date, &request.inputs)?;
    let generated = generate(&template, &filled).await?;
    let mut link_display_cache = LinkDisplayCache::new();
    let mut inserted_ids = Vec::with_capacity(generated.rows.len());
    for row in &generated.rows {
        let insert = TransactionalInsert {
            profile_name: request.profile_name.clone(),
            table_name: template.target.name.clone(),
            row: IncomingRow::Physical(physical_row(&template, &filled, row)),
            // The template does not know the table's scripts; the server
            // computes any script column the row leaves out.
            computed: ComputedValues::Server,
            actor: writer.actor,
            user_timezone: writer.timezone.clone(),
            phone_country: writer.phone_country.clone(),
        };
        let response =
            insert_row_in_transaction(db, &mut tx, insert, indexer_tx, &mut link_display_cache)
                .await?;
        inserted_ids.push(response.inserted_id);
    }
    let response = api::ApplyPostingTemplateResponse {
        posting: Some(preview_proto(&template, &generated)),
        inserted_ids,
    };
    sqlx::query("UPDATE post_runs SET response = $1 WHERE id = $2")
        .bind(response.encode_to_vec())
        .bind(application_id)
        .execute(&mut *tx)
        .await
        .map_err(crate::error::internal)?;
    tx.commit().await.map_err(crate::error::internal)?;
    if !response.inserted_ids.is_empty() {
        notify_indexer(
            indexer_tx,
            IndexCommand::BulkAddOrUpdate(BulkIndexCommandData {
                profile_name: request.profile_name.clone(),
                table_name: template.target.name.clone(),
                row_ids: response.inserted_ids.clone(),
            }),
        );
    }
    Ok(response)
}

/// Loads an applicable template and its profile's schema ID under the shared
/// template lock.
async fn active_template(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    template_id: i64,
) -> Result<(i64, Template), Status> {
    if template_id <= 0 {
        return Err(crate::i18n::status(Code::NotFound, "server-c374838a346a"));
    }
    let schema_id =
        crate::catalog::shared::table_resolution::require_data_scope(&mut **tx, profile_name)
            .await?;
    let selected = crate::capabilities::for_profile_on(&mut **tx, profile_name).await?;
    if !selected.contains(ID) || !selected.contains("accounting") {
        return Err(crate::i18n::status(
            Code::FailedPrecondition,
            "server-3e7df335223b",
        ));
    }
    storage::lock(tx, schema_id, false).await?;
    let template =
        storage::load(&mut **tx, schema_id, template_id, storage::Scripts::Stored).await?;
    if !template.active {
        return Err(crate::i18n::status(
            Code::FailedPrecondition,
            "server-0fb643caba80",
        ));
    }
    template.validate_complete()?;
    Ok((schema_id, template))
}

/// Reserves the idempotency key. `None` means this actor already used it.
async fn reserve(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    template: &Template,
    writer: &Writer,
    request_hash: Vec<u8>,
) -> Result<Option<i64>, Status> {
    sqlx::query_scalar(
        "INSERT INTO post_runs (schema_id, template_id, template_version, actor_id, idempotency_key, request_hash)
         VALUES ($1, $2, $3, $4, $5, $6)
         ON CONFLICT (actor_id, idempotency_key) DO NOTHING RETURNING id",
    )
    .bind(schema_id)
    .bind(template.id)
    .bind(template.version)
    .bind(writer.actor)
    .bind(writer.idempotency_key)
    .bind(request_hash)
    .fetch_optional(&mut **tx)
    .await
    .map_err(crate::error::internal)
}

/// The stored response of an earlier request with this actor's idempotency
/// key, or `None` when the key is unused.
async fn replay(
    connection: &mut PgConnection,
    schema_id: i64,
    writer: &Writer,
    request: &api::ApplyPostingTemplateRequest,
) -> Result<Option<api::ApplyPostingTemplateResponse>, Status> {
    let Some(row) = sqlx::query(
        "SELECT schema_id, request_hash, response FROM post_runs
         WHERE actor_id = $1 AND idempotency_key = $2",
    )
    .bind(writer.actor)
    .bind(writer.idempotency_key)
    .fetch_optional(connection)
    .await
    .map_err(crate::error::internal)?
    else {
        return Ok(None);
    };
    let same_request = row
        .try_get::<i64, _>("schema_id")
        .map_err(crate::error::internal)?
        == schema_id
        && row
            .try_get::<Vec<u8>, _>("request_hash")
            .map_err(crate::error::internal)?
            == request_hash(request);
    if !same_request {
        return Err(crate::i18n::status(
            Code::AlreadyExists,
            "server-dc841f32a3b8",
        ));
    }
    let response = row
        .try_get::<Option<Vec<u8>>, _>("response")
        .map_err(crate::error::internal)?
        .ok_or_else(|| {
            crate::error::internal("Committed posting template application has no response")
        })?;
    api::ApplyPostingTemplateResponse::decode(response.as_slice())
        .map(Some)
        .map_err(crate::error::internal)
}

fn request_hash(request: &api::ApplyPostingTemplateRequest) -> Vec<u8> {
    fn field(hasher: &mut Sha256, value: &[u8]) {
        hasher.update((value.len() as u64).to_be_bytes());
        hasher.update(value);
    }
    let mut hasher = Sha256::new();
    field(&mut hasher, request.profile_name.as_bytes());
    field(&mut hasher, &request.template_id.to_be_bytes());
    field(&mut hasher, request.document.as_bytes());
    field(&mut hasher, request.date.as_bytes());
    let mut inputs = request.inputs.iter().collect::<Vec<_>>();
    inputs.sort_unstable();
    for (key, value) in inputs {
        field(&mut hasher, key.as_bytes());
        field(&mut hasher, value.as_bytes());
    }
    hasher.finalize().to_vec()
}

fn physical_row(
    template: &Template,
    filled: &Filled,
    row: &super::evaluate::GeneratedRow,
) -> PhysicalRow<Cell> {
    let target = &template.target;
    let amount_column = match row.line.side() {
        AccountSide::Debit => &target.debit_column,
        AccountSide::Credit => &target.credit_column,
    };
    let mut data = HashMap::from([
        (
            target.document_column.clone(),
            Cell::Text(filled.document.clone()),
        ),
        (target.date_column.clone(), Cell::Temporal(filled.date.to_string())),
        // Accounting's value binding resolves the account path to its ledger account.
        (
            target.account_column.clone(),
            Cell::Text(row.line.account().as_external()),
        ),
        (amount_column.clone(), Cell::Money(row.line.money())),
    ]);
    for (column, value) in &row.values {
        data.insert(column.physical.clone(), value.clone());
    }
    PhysicalRow::from_storage(data)
}

fn preview_proto(template: &Template, generated: &Generated) -> api::PostingTemplatePreview {
    api::PostingTemplatePreview {
        template_id: template.id,
        template_version: template.version,
        table_name: template.target.name.clone(),
        currency: template.target.currency.clone(),
        rows: generated
            .rows
            .iter()
            .map(|row| api::GeneratedPostingRow {
                template_line_id: row.line_id,
                account: row.line.account().as_external(),
                side: side_to_proto(row.line.side()) as i32,
                amount: Some(money_to_proto(&row.line.money())),
                values: row
                    .values
                    .iter()
                    .map(|(column, value)| (column.public_name.clone(), value.to_string()))
                    .collect(),
            })
            .collect(),
        total_debit: Some(money_to_proto(&generated.posting.total_debit())),
        total_credit: Some(money_to_proto(&generated.posting.total_credit())),
    }
}
