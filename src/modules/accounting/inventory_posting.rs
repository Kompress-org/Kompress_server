use std::collections::BTreeMap;

use common::proto::komp_ac::accounting::{JournalLineInput, JournalSide, PostJournalRequest};
use jiff::civil::Date;
use jiff_sqlx::ToSqlx;
use sqlx::{Acquire, Postgres, Transaction};
use tonic::Status;

use crate::auth::rbac::{self, action};
use crate::capabilities::contracts::OperationContext;
use crate::column_types::money::IsoMoney;

use super::periods::{PeriodStatus, lifecycle};

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum InventoryPeriodPolicy {
    RequireOpen,
    CurrentOpenAdjustment { date: Date, reason: String },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct InventoryRecognition {
    pub effective_date: Date,
    pub posting_date: Date,
    pub posting_period_id: i64,
    pub adjustment_reason: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct InventoryAccountPair {
    pub asset: i64,
    pub offset: i64,
}

#[derive(Clone, Debug)]
pub(crate) struct InventoryPosting {
    pub accounts: InventoryAccountPair,
    // Signed asset change: positive debits the asset; negative credits it.
    pub carrying_delta: IsoMoney,
    pub description: String,
}

pub(crate) async fn resolve_inventory_recognition(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    effective: Date,
    policy: &InventoryPeriodPolicy,
) -> Result<InventoryRecognition, Status> {
    lifecycle::lock_schema_periods_shared(tx, schema_id).await?;
    let profiles = sqlx::query_as::<_, (jiff_sqlx::Date, jiff_sqlx::Date, PeriodStatus)>(
        "SELECT period_start, period_end, status FROM accounting_periods WHERE schema_id = $1 AND financial_year_id IS NULL",
    ).bind(schema_id).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    let [(start, end, status)] = profiles.as_slice() else {
        return Err(Status::failed_precondition(
            "Configure this profile's accounting dates before recognizing inventory",
        ));
    };
    if effective < start.to_jiff() || effective > end.to_jiff() {
        return Err(Status::invalid_argument(
            "Inventory recognition belongs outside this accounting profile; use an explicit profile carryforward or correction workflow",
        ));
    }
    if *status != PeriodStatus::Open {
        return Err(Status::failed_precondition(
            "The accounting profile is closed; use its authorized reopen workflow before posting inventory",
        ));
    }
    let protected: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM accounting_periods WHERE schema_id = $1 AND financial_year_id IS NOT NULL AND status = 'closed' AND $2 <= period_end)",
    ).bind(schema_id).bind(effective.to_sqlx()).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    let (posting_date, adjustment_reason) = if protected {
        match policy {
            InventoryPeriodPolicy::RequireOpen => {
                return Err(Status::failed_precondition(
                    "Inventory affects a closed accounting period; choose an authorized reopen or an explicit current-open-period adjustment",
                ));
            }
            InventoryPeriodPolicy::CurrentOpenAdjustment { date, reason } => {
                if *date <= effective
                    || reason.trim().is_empty()
                    || reason.len() > 2048
                    || reason.chars().any(char::is_control)
                {
                    return Err(Status::invalid_argument(
                        "A closed-period inventory adjustment requires a later posting date and a printable reason of at most 2048 bytes",
                    ));
                }
                (*date, Some(reason.clone()))
            }
        }
    } else {
        (effective, None)
    };
    let posting_period_id =
        lifecycle::resolve_accounting_period(tx, schema_id, posting_date).await?;
    Ok(InventoryRecognition {
        effective_date: effective,
        posting_date,
        posting_period_id,
        adjustment_reason,
    })
}

pub(crate) async fn post_inventory_changes(
    tx: &mut Transaction<'_, Postgres>,
    context: &OperationContext<'_>,
    journal_name: &str,
    recognition: &InventoryRecognition,
    policy: &InventoryPeriodPolicy,
    changes: &[InventoryPosting],
) -> Result<Option<i64>, Status> {
    let mut savepoint = tx.begin().await.map_err(crate::error::internal)?;
    let result = post_inner(
        &mut savepoint,
        context,
        journal_name,
        recognition,
        policy,
        changes,
    )
    .await;
    match result {
        Ok(id) => {
            savepoint.commit().await.map_err(crate::error::internal)?;
            Ok(id)
        }
        Err(error) => {
            savepoint.rollback().await.map_err(crate::error::internal)?;
            Err(error)
        }
    }
}

async fn post_inner(
    tx: &mut Transaction<'_, Postgres>,
    context: &OperationContext<'_>,
    journal_name: &str,
    recognition: &InventoryRecognition,
    policy: &InventoryPeriodPolicy,
    changes: &[InventoryPosting],
) -> Result<Option<i64>, Status> {
    let role: Option<String> = sqlx::query_scalar("SELECT role FROM users WHERE id = $1")
        .bind(context.actor_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
    if role.as_deref() != Some(context.role) {
        return Err(Status::permission_denied(
            "Accounting actor role changed; refresh authentication",
        ));
    }
    rbac::authorize_journal_for_role(context.role, context.profile_name, action::INSERT)?;
    let relations =
        super::relations::resolve_accounting_relations_in_transaction(tx, context.profile_name)
            .await?;
    let schema_id = relations.schema_id();
    let fresh =
        resolve_inventory_recognition(tx, schema_id, recognition.effective_date, policy).await?;
    if fresh != *recognition {
        return Err(Status::failed_precondition(
            "Inventory accounting periods changed; refresh the posting preview",
        ));
    }
    let currency = super::relations::accounting_currency(tx, &relations).await?;
    let accounts = super::accounts::tracking::resolve_account_tracking_relation(
        &mut **tx,
        context.profile_name,
    )
    .await?;
    let mut paths = BTreeMap::new();
    for change in changes {
        if change.carrying_delta.currency().iso_alpha_code != currency {
            return Err(Status::invalid_argument(
                "Inventory posting currency differs from the accounting profile",
            ));
        }
        if change.accounts.asset <= 0
            || change.accounts.offset <= 0
            || change.accounts.asset == change.accounts.offset
        {
            return Err(Status::invalid_argument(
                "Inventory recognition requires distinct valid asset and offset accounts",
            ));
        }
        for id in [change.accounts.asset, change.accounts.offset] {
            if paths.contains_key(&id) {
                continue;
            }
            let path: Option<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "SELECT full_path FROM {} WHERE schema_id = $1 AND id = $2 AND deleted = FALSE AND denomination_currency = $3", accounts.storage(),
            ))).bind(schema_id).bind(id).bind(&currency).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
            paths.insert(id, path.ok_or_else(|| Status::failed_precondition("Inventory account is missing, deleted, in another profile or denominated in another currency"))?);
        }
    }
    let mut lines = Vec::new();
    let mut expected_accounts = Vec::new();
    for change in changes {
        if change.carrying_delta.is_zero() {
            continue;
        }
        let positive = change.carrying_delta.amount().is_sign_positive();
        for (id, side) in [
            (
                change.accounts.asset,
                if positive {
                    JournalSide::Debit
                } else {
                    JournalSide::Credit
                },
            ),
            (
                change.accounts.offset,
                if positive {
                    JournalSide::Credit
                } else {
                    JournalSide::Debit
                },
            ),
        ] {
            lines.push(JournalLineInput {
                account: paths[&id].clone(),
                side: side.into(),
                amount: change.carrying_delta.abs().amount().normalize().to_string(),
                description: change.description.clone(),
                ..Default::default()
            });
            expected_accounts.push(id);
        }
    }
    if lines.is_empty() {
        return Ok(None);
    }
    let id = super::posting::post_journal_in_transaction(
        tx,
        PostJournalRequest {
            profile_name: context.profile_name.into(),
            journal_name: journal_name.into(),
            currency,
            description: format!(
                "Inventory value effective {} / recognized {}",
                recognition.effective_date, recognition.posting_date
            ),
            accounting_date: recognition.posting_date.to_string(),
            lines,
            ..Default::default()
        },
        Some(context.actor_id),
    )
    .await?;
    // Account paths are the journal API boundary; retained inventory mappings use IDs.
    // Check the actual posted identities so a concurrent rename cannot redirect value.
    let posted: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT account_ref FROM {} WHERE schema_id = $1 AND journal_entry_id = $2 AND deleted = FALSE ORDER BY line_number", relations.journal_lines_storage(),
    ))).bind(schema_id).bind(id).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    if posted != expected_accounts {
        return Err(Status::aborted(
            "Inventory account identities changed during posting; refresh the operation",
        ));
    }
    let balance = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT balance FROM {} WHERE schema_id = $1 AND id = $2",
        relations.general_ledger_storage(),
    )))
    .bind(schema_id)
    .bind(id)
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    if !crate::column_types::stored_decimal::read(&balance, "balance")
        .map_err(crate::error::internal)?
        .is_zero()
    {
        return Err(Status::data_loss("Inventory journal is not balanced"));
    }
    Ok(Some(id))
}
