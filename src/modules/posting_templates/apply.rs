use std::collections::HashMap;

use common::domain::{InvalidValue, Reviewed};
use common::proto::kompress::posting_templates as api;
use prost::Message;
use sha2::{Digest, Sha256};
use sqlx::{PgConnection, Postgres, Transaction};
use tokio::sync::mpsc;
use tonic::{Code, Status};
use uuid::Uuid;

use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::row_data::PhysicalRow;
use crate::column_types::money::money_to_proto;
use crate::db::DatabaseContext;
use crate::modules::accounting::posting::AccountSide;
use crate::search::{BulkIndexCommandData, IndexCommand, notify_indexer};
use crate::catalog::shared::link_paths::LinkDisplayCache;
use crate::tables_data::operations::post_table_data::{
    IncomingRow, TransactionalInsert, insert_row_in_transaction,
};
use crate::tables_data::write_transaction;

use super::evaluate::{Filled, Generated, generate};
use super::model::{Template, side_to_proto};
use super::review::{self, Scope};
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
        template_revision: template.revision,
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
    actor: Uuid,
    request: api::PreviewPostingTemplateRequest,
) -> Result<api::PostingTemplatePreview, Status> {
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let (schema_id, template) =
        active_template(&mut tx, &request.profile_name, request.template_id).await?;
    let filled = Filled::parse(&template, &request.document, &request.date, &request.inputs)?;
    let generated = generate(&template, &filled).await?;
    let scope = Scope { actor, schema_id, profile_name: &request.profile_name };
    let token = review::token(&mut tx, &scope, &template, &filled, &generated).await?;
    tx.rollback().await.map_err(crate::error::internal)?;
    Ok(api::PostingTemplatePreview {
        review_token: token.into(),
        ..preview_proto(&template, &generated)
    })
}

/// What this operation posted, or `None` when it is a new one. It is asked
/// before anything else: the template can be changed or switched off since.
pub(super) async fn posted(
    db: &DatabaseContext,
    actor: Uuid,
    idempotency_key: Uuid,
    request: &api::ApplyPostingTemplateRequest,
) -> Result<Option<api::ApplyPostingTemplateResponse>, Status> {
    let mut connection = db.acquire().await.map_err(crate::error::internal)?;
    let schema_id = crate::catalog::shared::table_resolution::require_data_scope(
        &mut *connection,
        &request.profile_name,
    )
    .await?;
    replay(&mut connection, schema_id, actor, idempotency_key, request).await
}

pub(super) async fn apply(
    db: &DatabaseContext,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    writer: &Writer,
    request: api::ApplyPostingTemplateRequest,
) -> Result<api::ApplyPostingTemplateResponse, Status> {
    let reviewed = Reviewed::<api::PreviewPostingTemplateRequest>::try_from(request.clone());
    let (response, target) =
        write_transaction::retry(|| apply_attempt(db, indexer_tx, writer, &request, &reviewed)).await?;
    if let Some(table_name) = target {
        notify_indexer(
            indexer_tx,
            IndexCommand::BulkAddOrUpdate(BulkIndexCommandData {
                profile_name: request.profile_name,
                table_name,
                row_ids: response.inserted_ids.clone(),
            }),
        );
    }
    Ok(response)
}

async fn apply_attempt(
    db: &DatabaseContext,
    indexer_tx: &mpsc::Sender<IndexCommand>,
    writer: &Writer,
    request: &api::ApplyPostingTemplateRequest,
    reviewed: &Result<Reviewed<api::PreviewPostingTemplateRequest>, InvalidValue>,
) -> Result<(api::ApplyPostingTemplateResponse, Option<String>), Status> {
    let mut tx = write_transaction::begin(db).await?;
    let schema_id = crate::catalog::shared::table_resolution::require_data_scope(
        &mut *tx,
        &request.profile_name,
    )
    .await?;
    // A retry returns what the first request booked, even if the template
    // has changed since and its preview is no longer current.
    if let Some(response) =
        replay(&mut tx, schema_id, writer.actor, writer.idempotency_key, request).await?
    {
        tx.rollback().await.map_err(crate::error::internal)?;
        return Ok((response, None));
    }
    let reviewed = reviewed
        .as_ref()
        .map_err(|_| crate::i18n::status(Code::InvalidArgument, "server-posting-review-required"))?;
    let (_, template) =
        active_template(&mut tx, &request.profile_name, request.template_id).await?;
    // The target keeps its definition, scripts and rules until the rows are in.
    crate::catalog::repo::tables::lock_for_share(&mut *tx, template.target.id)
        .await
        .map_err(crate::error::database)?;
    let Some(application_id) =
        reserve(&mut tx, schema_id, &template, writer, request_hash(request)).await?
    else {
        // The same key was committed concurrently.
        let response = replay(&mut tx, schema_id, writer.actor, writer.idempotency_key, request)
            .await?
            .ok_or_else(|| crate::error::internal("Posting template application vanished"))?;
        tx.rollback().await.map_err(crate::error::internal)?;
        return Ok((response, None));
    };

    let filled = Filled::parse(&template, &request.document, &request.date, &request.inputs)?;
    let generated = generate(&template, &filled).await?;
    let scope = Scope { actor: writer.actor, schema_id, profile_name: &request.profile_name };
    let current = review::token(&mut tx, &scope, &template, &filled, &generated).await?;
    // Refusing drops the transaction, so the operation stays unused.
    if !reviewed.is_current(&current) {
        return Err(crate::i18n::status(Code::FailedPrecondition, "server-posting-review-stale"));
    }
    let mut link_display_cache = LinkDisplayCache::new();
    let mut inserted_ids = Vec::with_capacity(generated.rows.len());
    for row in &generated.rows {
        let insert = TransactionalInsert {
            profile_name: request.profile_name.clone(),
            table_name: template.target.name.clone(),
            row: IncomingRow::MappedInputs(physical_row(&template, &filled, row)),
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
    sqlx::query!("UPDATE post_runs SET response = $1 WHERE id = $2", response.encode_to_vec(), application_id)
        .execute(&mut *tx)
        .await
        .map_err(crate::error::internal)?;
    write_transaction::commit(tx, Some(writer.actor)).await?;
    let target = (!response.inserted_ids.is_empty()).then_some(template.target.name);
    Ok((response, target))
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
    sqlx::query_scalar!(
        "INSERT INTO post_runs (schema_id, template_id, template_version, actor_id, idempotency_key, request_hash)
         VALUES ($1, $2, $3, $4, $5, $6)
         ON CONFLICT (actor_id, idempotency_key) DO NOTHING RETURNING id",
        schema_id,
        template.id,
        template.revision,
        writer.actor,
        writer.idempotency_key,
        request_hash,
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(crate::error::internal)
}

/// The stored response of an earlier request with this actor's idempotency
/// key, or `None` when the key is unused.
async fn replay(
    connection: &mut PgConnection,
    schema_id: i64,
    actor: Uuid,
    idempotency_key: Uuid,
    request: &api::ApplyPostingTemplateRequest,
) -> Result<Option<api::ApplyPostingTemplateResponse>, Status> {
    let Some(row) = sqlx::query!(
        "SELECT schema_id, request_hash, response FROM post_runs
         WHERE actor_id = $1 AND idempotency_key = $2",
        actor,
        idempotency_key,
    )
    .fetch_optional(connection)
    .await
    .map_err(crate::error::internal)?
    else {
        return Ok(None);
    };
    let same_request = row.schema_id == schema_id && row.request_hash == request_hash(request);
    if !same_request {
        return Err(crate::i18n::status(
            Code::AlreadyExists,
            "server-dc841f32a3b8",
        ));
    }
    let response = row.response
        .ok_or_else(|| {
            crate::error::internal("Committed posting template application has no response")
        })?;
    api::ApplyPostingTemplateResponse::decode(response.as_slice())
        .map(Some)
        .map_err(crate::error::internal)
}

/// The filled in values, which is what an operation posts. The hash is saved
/// with it. The review token stays out: an operation that was refused once is
/// repeated with the token of a new preview, and older ones had none.
pub(super) fn request_hash(request: &api::ApplyPostingTemplateRequest) -> Vec<u8> {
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
            Cell::Text(row.line.account().to_string()),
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
        template_revision: template.revision,
        table_name: template.target.name.clone(),
        currency: template.target.currency.clone(),
        rows: generated
            .rows
            .iter()
            .map(|row| api::GeneratedPostingRow {
                template_line_id: row.line_id,
                account: row.line.account().to_string(),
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
        // Only a preview is confirmed. The saved answer of a posting has none.
        review_token: String::new(),
    }
}
