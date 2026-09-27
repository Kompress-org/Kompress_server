use jiff_sqlx::ToSqlx;
use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::{PgPool, Postgres, Row, Transaction};
use tonic::Status;
use uuid::Uuid;

use crate::auth::rbac::{self, action};
use crate::capabilities::contracts::OperationContext;
use crate::modules::accounting::inventory as books;

use super::accounting::{
    self, AccountingOptions, BusinessDate, ObligationState, OpenAdjustment, PreparedObligation,
    Recognition,
};
use super::accounting_effects::EffectKind;
use super::accounting_rules::Rule;
use super::configuration::Settings;
use super::configuration_model::RecognitionTrigger;
use super::operation_model::OperationState;
use super::snapshot::fingerprint;
use super::{operations, tables};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Request {
    pub obligation_ids: Vec<i64>,
    pub date: BusinessDate,
    pub reason: String,
    pub adjustment: Option<OpenAdjustment>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Item {
    pub obligation: PreparedObligation,
    pub pool_id: i64,
    pub generation: i64,
    pub active_calculation_id: i64,
    pub recognition: Recognition,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Prepared {
    pub format_version: u32,
    pub request: Request,
    pub policy_fingerprint: String,
    pub items: Vec<Item>,
}

#[derive(Clone, Debug)]
pub(super) struct Preview {
    pub run_id: i64,
    pub state: OperationState,
    pub fingerprint: String,
    pub prepared: Prepared,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct PostedItem {
    pub obligation_id: i64,
    pub journal_id: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct Applied {
    pub run_id: i64,
    pub items: Vec<PostedItem>,
}

fn reason(value: &str) -> Result<(), Status> {
    if value.trim().is_empty() || value.len() > 2048 || value.chars().any(char::is_control) {
        return Err(Status::invalid_argument(
            "Inventory recognition requires a printable reason of at most 2048 bytes",
        ));
    }
    Ok(())
}

fn validate(request: &mut Request) -> Result<(), Status> {
    reason(&request.reason)?;
    request.obligation_ids.sort_unstable();
    if request.obligation_ids.is_empty()
        || request.obligation_ids.len() > 1000
        || request.obligation_ids.iter().any(|id| *id <= 0)
        || request
            .obligation_ids
            .windows(2)
            .any(|pair| pair[0] == pair[1])
    {
        return Err(Status::invalid_argument(
            "Select between one and 1000 distinct pending inventory obligations",
        ));
    }
    if let Some(adjustment) = &request.adjustment {
        reason(&adjustment.reason)?;
    }
    Ok(())
}

async fn authorize(
    pool: &PgPool,
    context: &OperationContext<'_>,
    write: bool,
) -> Result<(), Status> {
    operations::authorize(pool, context, None).await?;
    rbac::authorize_table_for_role(
        pool,
        context.role,
        context.profile_name,
        tables::ACCOUNTING_OBLIGATIONS,
        action::READ,
    )
    .await?;
    rbac::authorize_table_for_role(
        pool,
        context.role,
        context.profile_name,
        tables::RECOGNITION_RUNS,
        if write { action::INSERT } else { action::READ },
    )
    .await?;
    rbac::authorize_journal_for_role(context.role, context.profile_name, action::READ)?;
    if write {
        rbac::authorize_journal_for_role(context.role, context.profile_name, action::INSERT)?;
    }
    Ok(())
}

fn options(request: &Request) -> AccountingOptions {
    AccountingOptions {
        adjustment: request.adjustment.clone(),
        opening: None,
    }
}

async fn authorize_items(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    role: &str,
    prepared: &Prepared,
) -> Result<(), Status> {
    let mut checked = BTreeSet::new();
    for item in &prepared.items {
        if !checked.insert(item.pool_id) {
            continue;
        }
        let table_id: i64 = sqlx::query_scalar(
            "SELECT item_table_id FROM inventory_pools WHERE schema_id = $1 AND id = $2",
        )
        .bind(schema_id)
        .bind(item.pool_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(crate::error::internal)?
        .ok_or_else(|| Status::data_loss("Inventory recognition pool is missing"))?;
        rbac::authorize_catalogue_read_on(&mut **tx, role, table_id).await?;
    }
    Ok(())
}

async fn build(
    tx: &mut Transaction<'_, Postgres>,
    context: &OperationContext<'_>,
    schema_id: i64,
    request: Request,
) -> Result<Prepared, Status> {
    let settings = Settings::load(&mut **tx, schema_id).await?;
    if !settings.accounting_enabled {
        return Err(Status::failed_precondition(
            "Enable inventory accounting before recognizing pending amounts",
        ));
    }
    books::coordinate_inventory_accounting(tx, schema_id).await?;
    let policy = accounting::period_policy(&settings, Some(&options(&request)))?;
    let rows = sqlx::query(
        "SELECT obligation.id, obligation.event_id, obligation.effect, obligation.rule_id, obligation.state,
                obligation.evidence, obligation.amount, obligation.currency, obligation.journal_id,
                pool.id AS pool_id, pool.generation, pool.active_calculation_id, pool.item_table_id
         FROM inventory_accounting_obligations obligation
         JOIN inventory_calculations calculation ON calculation.schema_id = obligation.schema_id AND calculation.id = obligation.calculation_id
         JOIN inventory_pools pool ON pool.schema_id = calculation.schema_id AND pool.id = calculation.pool_id
         WHERE obligation.schema_id = $1 AND obligation.id = ANY($2)
         ORDER BY obligation.id FOR UPDATE OF obligation",
    ).bind(schema_id).bind(&request.obligation_ids).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    if rows.len() != request.obligation_ids.len() {
        return Err(Status::not_found(
            "Inventory obligations were not found in this profile",
        ));
    }
    let selected: BTreeSet<i64> = request.obligation_ids.iter().copied().collect();
    let mut items = Vec::new();
    let mut checked_tables = BTreeSet::new();
    let mut checked_events = BTreeSet::new();
    for row in rows {
        let table_id: i64 = row
            .try_get("item_table_id")
            .map_err(crate::error::internal)?;
        if checked_tables.insert(table_id) {
            rbac::authorize_catalogue_read_on(&mut **tx, context.role, table_id).await?;
        }
        let state: String = row.try_get("state").map_err(crate::error::internal)?;
        match ObligationState::parse(&state)? {
            ObligationState::Pending => {}
            ObligationState::Posted | ObligationState::NoMonetaryEffect => {
                return Err(Status::failed_precondition(
                    "An inventory obligation is no longer pending; refresh the recognition preview",
                ));
            }
        }
        let obligation: PreparedObligation =
            serde_json::from_value(row.try_get("evidence").map_err(crate::error::internal)?)
                .map_err(|error| {
                    Status::data_loss(format!("Invalid inventory obligation evidence: {error}"))
                })?;
        let id: i64 = row.try_get("id").map_err(crate::error::internal)?;
        let event: i64 = row.try_get("event_id").map_err(crate::error::internal)?;
        let effect = EffectKind::parse(
            &row.try_get::<String, _>("effect")
                .map_err(crate::error::internal)?,
        )
        .map_err(|_| Status::data_loss("Unknown stored inventory accounting effect"))?;
        let currency: String = row.try_get("currency").map_err(crate::error::internal)?;
        let amount = crate::column_types::stored_decimal::read(&row, "amount")
            .map_err(crate::error::internal)?;
        if obligation.id != id
            || obligation.change.event.0 != event
            || obligation.change.kind != effect
            || obligation.rule.id
                != row
                    .try_get::<i64, _>("rule_id")
                    .map_err(crate::error::internal)?
            || obligation.state != ObligationState::Pending
            || obligation.recognition.is_some()
            || obligation.rule.trigger != RecognitionTrigger::ExplicitRecognition
            || obligation.change.carrying_delta.is_zero()
            || *obligation.change.carrying_delta.amount() != amount
            || currency != settings.currency
            || obligation.change.carrying_delta.currency().iso_alpha_code != currency
            || row
                .try_get::<Option<i64>, _>("journal_id")
                .map_err(crate::error::internal)?
                .is_some()
        {
            return Err(Status::data_loss(
                "Pending inventory obligation differs from its accepted evidence",
            ));
        }
        if checked_events.insert((event, effect)) {
            let pending: Vec<i64> = sqlx::query_scalar("SELECT id FROM inventory_accounting_obligations WHERE schema_id = $1 AND event_id = $2 AND effect = $3 AND state = 'pending' ORDER BY id")
                .bind(schema_id).bind(event).bind(effect.storage()).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
            if pending.iter().any(|id| !selected.contains(id)) {
                return Err(Status::failed_precondition(
                    "Recognize all pending corrections for each selected inventory effect together; refresh the selection",
                ));
            }
        }
        if request.date.0 < obligation.business_date.0 {
            return Err(Status::invalid_argument(
                "Deferred recognition cannot precede the inventory effect's accounting business date",
            ));
        }
        let rule = Rule::load(&mut **tx, schema_id, obligation.rule.id).await?;
        if rule != obligation.rule {
            return Err(Status::failed_precondition(
                "An accepted inventory accounting mapping changed",
            ));
        }
        rule.validate(tx, &settings).await?;
        let recognition = Recognition::from_books(
            books::resolve_inventory_recognition(tx, schema_id, request.date.0, &policy).await?,
        );
        accounting::journal_name(id)?;
        items.push(Item {
            obligation,
            pool_id: row.try_get("pool_id").map_err(crate::error::internal)?,
            generation: row.try_get("generation").map_err(crate::error::internal)?,
            active_calculation_id: row
                .try_get("active_calculation_id")
                .map_err(crate::error::internal)?,
            recognition,
        });
    }
    Ok(Prepared {
        format_version: 1,
        request,
        policy_fingerprint: fingerprint(&settings.snapshot())?,
        items,
    })
}

fn preview(id: i64, state: &str, value: Value) -> Result<Preview, Status> {
    let fingerprint = fingerprint(&value)?;
    let prepared: Prepared = serde_json::from_value(value).map_err(|error| {
        Status::data_loss(format!("Invalid inventory recognition preview: {error}"))
    })?;
    if prepared.format_version != 1 {
        return Err(Status::failed_precondition(
            "Unsupported inventory recognition preview version",
        ));
    }
    let state = OperationState::parse(state)?;
    if state == OperationState::Preparing {
        return Err(Status::data_loss(
            "Inventory recognition preparation was not completed",
        ));
    }
    Ok(Preview {
        run_id: id,
        state,
        fingerprint,
        prepared,
    })
}

pub(super) async fn prepare(
    pool: &PgPool,
    context: &OperationContext<'_>,
    request_key: Uuid,
    mut request: Request,
) -> Result<Preview, Status> {
    authorize(pool, context, true).await?;
    validate(&mut request)?;
    let request_fingerprint =
        fingerprint(&serde_json::to_value(&request).map_err(crate::error::internal)?)?;
    let mut tx = pool.begin().await.map_err(crate::error::internal)?;
    let schema_id = operations::scope(&mut tx, context.profile_name).await?;
    if let Some(row) = sqlx::query("SELECT id, request_fingerprint, state, prepared FROM inventory_recognition_runs WHERE schema_id = $1 AND actor_id = $2 AND request_key = $3 FOR UPDATE")
        .bind(schema_id).bind(context.actor_id).bind(request_key).fetch_optional(&mut *tx).await.map_err(crate::error::internal)? {
        if row.try_get::<String, _>("request_fingerprint").map_err(crate::error::internal)? != request_fingerprint {
            return Err(Status::already_exists("This inventory recognition request key has different inputs"));
        }
        let result = preview(row.try_get("id").map_err(crate::error::internal)?, &row.try_get::<String, _>("state").map_err(crate::error::internal)?, row.try_get("prepared").map_err(crate::error::internal)?)?;
        authorize_items(&mut tx, schema_id, context.role, &result.prepared).await?;
        tx.commit().await.map_err(crate::error::internal)?;
        return Ok(result);
    }
    let prepared = build(&mut tx, context, schema_id, request).await?;
    let value = serde_json::to_value(prepared).map_err(crate::error::internal)?;
    let id: i64 = sqlx::query_scalar("INSERT INTO inventory_recognition_runs (schema_id, actor_id, request_key, request_fingerprint, state, prepared) VALUES ($1, $2, $3, $4, 'ready', $5) RETURNING id")
        .bind(schema_id).bind(context.actor_id).bind(request_key).bind(request_fingerprint).bind(&value).fetch_one(&mut *tx).await.map_err(crate::error::internal)?;
    let result = preview(id, "ready", value)?;
    tx.commit().await.map_err(crate::error::internal)?;
    Ok(result)
}

pub(super) async fn get_preview(
    pool: &PgPool,
    context: &OperationContext<'_>,
    run_id: i64,
) -> Result<Preview, Status> {
    authorize(pool, context, false).await?;
    let mut tx = pool.begin().await.map_err(crate::error::internal)?;
    let schema_id = operations::scope(&mut tx, context.profile_name).await?;
    let row = sqlx::query("SELECT state, prepared FROM inventory_recognition_runs WHERE schema_id = $1 AND actor_id = $2 AND id = $3")
        .bind(schema_id).bind(context.actor_id).bind(run_id).fetch_optional(&mut *tx).await.map_err(crate::error::internal)?
        .ok_or_else(|| Status::not_found("Inventory recognition not found for this actor and profile"))?;
    let result = preview(
        run_id,
        &row.try_get::<String, _>("state")
            .map_err(crate::error::internal)?,
        row.try_get("prepared").map_err(crate::error::internal)?,
    )?;
    authorize_items(&mut tx, schema_id, context.role, &result.prepared).await?;
    tx.commit().await.map_err(crate::error::internal)?;
    Ok(result)
}

pub(super) async fn apply(
    pool: &PgPool,
    context: &OperationContext<'_>,
    run_id: i64,
    accepted_fingerprint: &str,
) -> Result<Applied, Status> {
    authorize(pool, context, true).await?;
    let mut tx = pool.begin().await.map_err(crate::error::internal)?;
    let schema_id = operations::scope(&mut tx, context.profile_name).await?;
    let row = sqlx::query("SELECT state, prepared, result FROM inventory_recognition_runs WHERE schema_id = $1 AND actor_id = $2 AND id = $3 FOR UPDATE")
        .bind(schema_id).bind(context.actor_id).bind(run_id).fetch_optional(&mut *tx).await.map_err(crate::error::internal)?
        .ok_or_else(|| Status::not_found("Inventory recognition not found for this actor and profile"))?;
    let saved = preview(
        run_id,
        &row.try_get::<String, _>("state")
            .map_err(crate::error::internal)?,
        row.try_get("prepared").map_err(crate::error::internal)?,
    )?;
    if saved.fingerprint != accepted_fingerprint {
        return Err(Status::failed_precondition(
            "Accept the current inventory recognition preview before applying it",
        ));
    }
    authorize_items(&mut tx, schema_id, context.role, &saved.prepared).await?;
    if saved.state == OperationState::Applied {
        let result: Applied =
            serde_json::from_value(row.try_get("result").map_err(crate::error::internal)?)
                .map_err(|error| {
                    Status::data_loss(format!("Invalid inventory recognition result: {error}"))
                })?;
        tx.commit().await.map_err(crate::error::internal)?;
        return Ok(result);
    }
    if saved.state != OperationState::Ready {
        return Err(Status::failed_precondition(
            "Only a ready inventory recognition preview can be applied",
        ));
    }
    let current = build(&mut tx, context, schema_id, saved.prepared.request.clone()).await?;
    if fingerprint(&serde_json::to_value(&current).map_err(crate::error::internal)?)?
        != saved.fingerprint
    {
        return Err(Status::failed_precondition(
            "Inventory costs, accounting policy or periods changed; refresh the recognition preview",
        ));
    }
    let settings = Settings::load(&mut *tx, schema_id).await?;
    let policy = accounting::period_policy(&settings, Some(&options(&current.request)))?;
    let mut result = Applied {
        run_id,
        items: Vec::new(),
    };
    for item in &current.items {
        let obligation = &item.obligation;
        let journal_id = books::post_inventory_changes(
            &mut tx,
            context,
            &accounting::journal_name(obligation.id)?,
            &item.recognition.to_books(),
            &policy,
            &[books::InventoryPosting {
                accounts: obligation.rule.accounts(),
                carrying_delta: obligation.change.carrying_delta,
                description: format!(
                    "Inventory recognition {} obligation {}",
                    run_id, obligation.id
                ),
            }],
        )
        .await?
        .ok_or_else(|| {
            Status::data_loss("Pending inventory obligation did not produce its required journal")
        })?;
        sqlx::query("INSERT INTO inventory_recognition_items (schema_id, run_id, obligation_id, journal_id, evidence) VALUES ($1, $2, $3, $4, $5)")
            .bind(schema_id).bind(run_id).bind(obligation.id).bind(journal_id).bind(serde_json::to_value(item).map_err(crate::error::internal)?)
            .execute(&mut *tx).await.map_err(crate::error::internal)?;
        let changed = sqlx::query("UPDATE inventory_accounting_obligations SET state = 'posted', recognition_date = $1, journal_id = $2 WHERE schema_id = $3 AND id = $4 AND state = 'pending' AND journal_id IS NULL")
            .bind(item.recognition.posting.0.to_sqlx()).bind(journal_id).bind(schema_id).bind(obligation.id).execute(&mut *tx).await.map_err(crate::error::internal)?.rows_affected();
        if changed != 1 {
            return Err(Status::aborted(
                "Inventory obligation changed during recognition",
            ));
        }
        result.items.push(PostedItem {
            obligation_id: obligation.id,
            journal_id,
        });
    }
    sqlx::query("UPDATE inventory_recognition_runs SET state = 'applied', result = $1, applied_at = now() WHERE schema_id = $2 AND id = $3")
        .bind(serde_json::to_value(&result).map_err(crate::error::internal)?).bind(schema_id).bind(run_id).execute(&mut *tx).await.map_err(crate::error::internal)?;
    tx.commit().await.map_err(crate::error::internal)?;
    Ok(result)
}

pub(super) async fn cancel(
    pool: &PgPool,
    context: &OperationContext<'_>,
    run_id: i64,
    cancellation_reason: &str,
) -> Result<(), Status> {
    authorize(pool, context, true).await?;
    reason(cancellation_reason)?;
    let mut tx = pool.begin().await.map_err(crate::error::internal)?;
    let schema_id = operations::scope(&mut tx, context.profile_name).await?;
    let row = sqlx::query("SELECT state, prepared FROM inventory_recognition_runs WHERE schema_id = $1 AND actor_id = $2 AND id = $3 FOR UPDATE")
        .bind(schema_id).bind(context.actor_id).bind(run_id).fetch_optional(&mut *tx).await.map_err(crate::error::internal)?
        .ok_or_else(|| Status::not_found("Inventory recognition not found for this actor and profile"))?;
    let saved = preview(
        run_id,
        &row.try_get::<String, _>("state")
            .map_err(crate::error::internal)?,
        row.try_get("prepared").map_err(crate::error::internal)?,
    )?;
    authorize_items(&mut tx, schema_id, context.role, &saved.prepared).await?;
    match saved.state {
        OperationState::Cancelled => {}
        OperationState::Ready => {
            sqlx::query("UPDATE inventory_recognition_runs SET state = 'cancelled', result = $1 WHERE schema_id = $2 AND id = $3")
                .bind(json!({ "reason": cancellation_reason, "cancelled_by": context.actor_id })).bind(schema_id).bind(run_id)
                .execute(&mut *tx).await.map_err(crate::error::internal)?;
        }
        _ => {
            return Err(Status::failed_precondition(
                "Posted recognition requires an explicit inventory correction",
            ));
        }
    }
    tx.commit().await.map_err(crate::error::internal)?;
    Ok(())
}
