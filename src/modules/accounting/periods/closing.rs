//! Backend-only closing ranges inside a profile's financial-year workspace.

use common::proto::komp_ac::accounting::{
    AccountingPeriod, CloseAccountingPeriodRequest, ConfigureClosingPeriodRequest,
    ListAccountingPeriodsResponse,
};
use jiff::civil::Date;
use jiff_sqlx::ToSqlx;
use sqlx::{PgPool, Postgres, Transaction};
use tonic::Status;
use uuid::Uuid;

use super::{PeriodStatus, lifecycle};

fn db(error: sqlx::Error) -> Status {
    crate::error::internal(error)
}

pub async fn configure_closing_period(
    pool: &PgPool,
    request: ConfigureClosingPeriodRequest,
) -> Result<AccountingPeriod, Status> {
    let start = lifecycle::parse_accounting_date(&request.period_start, "period_start")?;
    let kind = lifecycle::resolve_period_type(request.period_type)?;
    let end = lifecycle::period_span_end(start, kind, &request.period_end)?;
    let mut tx = pool.begin().await.map_err(db)?;
    let schema_id: i64 = sqlx::query_scalar(
        "SELECT schema_id FROM accounting_periods WHERE id = $1 AND financial_year_id IS NULL",
    )
    .bind(request.financial_year_id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(db)?
    .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-ce31e1ba898a"))?;
    lifecycle::lock_schema_periods_exclusive(&mut tx, schema_id).await?;
    lifecycle::ensure_profile_unapproved(&mut tx, schema_id, "configured").await?;
    let annual = lifecycle::load_period(&mut *tx, request.financial_year_id).await?;
    crate::capabilities::runtime::selection::require_enabled_on(
        &mut *tx,
        &annual.profile_name,
        "accounting",
    )
    .await?;
    if annual.status != i32::from(common::proto::komp_ac::accounting::AccountingPeriodStatus::Open)
    {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-8e3f96211f9b",
        ));
    }
    let year_start = lifecycle::parse_accounting_date(&annual.period_start, "period_start")?;
    let year_end = lifecycle::parse_accounting_date(&annual.period_end, "period_end")?;
    let existing = sqlx::query_as::<_, (i64, jiff_sqlx::Date, jiff_sqlx::Date, String)>(
        "SELECT id, period_start, period_end, period_type FROM accounting_periods WHERE financial_year_id = $1 ORDER BY period_start",
    ).bind(annual.id).fetch_all(&mut *tx).await.map_err(db)?;
    if let Some((id, _, _, _)) = existing.iter().find(|(_, a, b, t)| {
        a.to_jiff() == start && b.to_jiff() == end && t == lifecycle::period_type_code(kind)
    }) {
        return lifecycle::load_period(&mut *tx, *id).await;
    }
    let has_parent_journals: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM general_ledger WHERE schema_id = $1 AND accounting_period_id = $2)",
    ).bind(schema_id).bind(annual.id).fetch_one(&mut *tx).await.map_err(db)?;
    if has_parent_journals {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-2792eb8a4d0a",
        ));
    }
    let expected_start = match existing.last() {
        Some((_, _, end, _)) => end.to_jiff().tomorrow().map_err(|_| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-2a47f040c792")
        })?,
        None => year_start,
    };
    validate_range(start, end, expected_start, year_end)?;
    let previous = existing
        .last()
        .map(|row| row.0)
        .or((annual.previous_period_id > 0).then_some(annual.previous_period_id));
    let id = insert(
        &mut tx,
        schema_id,
        annual.id,
        start,
        end,
        previous,
        lifecycle::period_type_code(kind),
    )
    .await?;
    tx.commit().await.map_err(db)?;
    lifecycle::load_period(pool, id).await
}

fn validate_range(
    start: Date,
    end: Date,
    expected_start: Date,
    year_end: Date,
) -> Result<(), Status> {
    if start != expected_start || end < start || end > year_end {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-81e5da1621bd",
            &[
                ("v0", format!("{}", expected_start)),
                ("v1", format!("{}", year_end)),
            ],
        ));
    }
    Ok(())
}

async fn insert(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    year_id: i64,
    start: Date,
    end: Date,
    previous: Option<i64>,
    kind: &str,
) -> Result<i64, Status> {
    sqlx::query_scalar(
        "INSERT INTO accounting_periods (schema_id, financial_year_id, period_start, period_end, previous_period_id, period_type)
         VALUES ($1, $2, $3, $4, $5, $6) RETURNING id",
    ).bind(schema_id).bind(year_id).bind(start.to_sqlx()).bind(end.to_sqlx()).bind(previous).bind(kind)
        .fetch_one(&mut **tx).await.map_err(db)
}

pub async fn list_closing_periods(
    pool: &PgPool,
    year_id: i64,
) -> Result<ListAccountingPeriodsResponse, Status> {
    let mut tx = pool.begin().await.map_err(db)?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .execute(&mut *tx)
        .await
        .map_err(db)?;
    require_annual(&mut tx, year_id).await?;
    let annual = lifecycle::load_period(&mut *tx, year_id).await?;
    crate::capabilities::runtime::selection::require_enabled_on(
        &mut *tx,
        &annual.profile_name,
        "accounting",
    )
    .await?;
    let ids = sqlx::query_scalar::<_, i64>(
        "SELECT id FROM accounting_periods WHERE financial_year_id = $1 ORDER BY period_start",
    )
    .bind(year_id)
    .fetch_all(&mut *tx)
    .await
    .map_err(db)?;
    let mut periods = Vec::with_capacity(ids.len());
    for id in ids {
        periods.push(lifecycle::load_period(&mut *tx, id).await?);
    }
    Ok(ListAccountingPeriodsResponse { periods })
}

pub(super) async fn require_annual(
    tx: &mut Transaction<'_, Postgres>,
    period_id: i64,
) -> Result<(), Status> {
    let annual: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM accounting_periods WHERE id = $1 AND financial_year_id IS NULL)")
        .bind(period_id).fetch_one(&mut **tx).await.map_err(db)?;
    if !annual {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-282b9cf069cb",
        ));
    }
    Ok(())
}

pub(super) async fn opening_period_id(
    tx: &mut Transaction<'_, Postgres>,
    period_id: i64,
) -> Result<i64, Status> {
    sqlx::query_scalar(
        "SELECT CASE WHEN child.period_start = parent.period_start THEN parent.id ELSE child.id END
         FROM accounting_periods child LEFT JOIN accounting_periods parent ON parent.id = child.financial_year_id WHERE child.id = $1",
    ).bind(period_id).fetch_optional(&mut **tx).await.map_err(db)?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-b7cd3a1f6a68"))
}

pub(super) async fn ensure_openings_mutable(
    tx: &mut Transaction<'_, Postgres>,
    year_id: i64,
) -> Result<(), Status> {
    require_annual(tx, year_id).await?;
    let closed: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM accounting_periods WHERE financial_year_id = $1 AND status = 'closed')")
        .bind(year_id).fetch_one(&mut **tx).await.map_err(db)?;
    if closed {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-9f281e3a8cd3",
        ));
    }
    Ok(())
}

pub(super) async fn ensure_final_period(
    tx: &mut Transaction<'_, Postgres>,
    year_id: i64,
) -> Result<(), Status> {
    let children = sqlx::query_as::<_, (i64, jiff_sqlx::Date)>("SELECT id, period_end FROM accounting_periods WHERE financial_year_id = $1 ORDER BY period_start")
        .bind(year_id).fetch_all(&mut **tx).await.map_err(db)?;
    let Some((last_id, last_end)) = children.last() else {
        return Ok(());
    };
    let (schema_id, year_end) = sqlx::query_as::<_, (i64, jiff_sqlx::Date)>(
        "SELECT schema_id, period_end FROM accounting_periods WHERE id = $1",
    )
    .bind(year_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(db)?;
    if last_end.to_jiff() < year_end.to_jiff() {
        insert(
            tx,
            schema_id,
            year_id,
            last_end
                .to_jiff()
                .tomorrow()
                .map_err(|_| crate::i18n::status(tonic::Code::OutOfRange, "server-1f772e4d3efd"))?,
            year_end.to_jiff(),
            Some(*last_id),
            "partial",
        )
        .await?;
    }
    Ok(())
}

pub(super) async fn close_remaining(
    tx: &mut Transaction<'_, Postgres>,
    year_id: i64,
    actor: Uuid,
) -> Result<(), Status> {
    ensure_final_period(tx, year_id).await?;
    let ids: Vec<i64> = sqlx::query_scalar(
        "SELECT id FROM accounting_periods WHERE financial_year_id = $1 ORDER BY period_start",
    )
    .bind(year_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(db)?;
    // Annual closing adjustments are already posted. Refresh the final internal snapshot
    // as part of the same annual close so it includes those year-end entries.
    let annual_adjustments: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM accounting_revaluation_runs WHERE period_id = $1 AND reversed_at IS NULL AND journal_id IS NOT NULL) OR EXISTS (SELECT 1 FROM accounting_profit_loss_transfer_runs WHERE period_id = $1 AND reversed_at IS NULL AND journal_id IS NOT NULL)",
    ).bind(year_id).fetch_one(&mut **tx).await.map_err(db)?;
    if annual_adjustments && let Some(last) = ids.last() {
        clear_snapshot(tx, *last).await?;
        sqlx::query("UPDATE accounting_periods SET status = 'open', closed_at = NULL, closed_by = NULL, denomination_balances_frozen = FALSE WHERE id = $1")
            .bind(last).execute(&mut **tx).await.map_err(db)?;
    }
    for id in ids {
        Box::pin(lifecycle::close_period_in_transaction(
            tx,
            &CloseAccountingPeriodRequest {
                period_id: id,
                revaluation_preview: String::new(),
            },
            actor,
            lifecycle::CloseMode::AnnualFinalization,
        ))
        .await?;
    }
    Ok(())
}

pub(super) async fn ensure_reopen_allowed(
    tx: &mut Transaction<'_, Postgres>,
    period_id: i64,
) -> Result<(), Status> {
    let parent = sqlx::query_scalar::<_, PeriodStatus>(
        "SELECT parent.status FROM accounting_periods child JOIN accounting_periods parent ON parent.id = child.financial_year_id WHERE child.id = $1",
    ).bind(period_id).fetch_optional(&mut **tx).await.map_err(db)?;
    if parent == Some(PeriodStatus::Closed) {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-e00f4a9a99a5",
        ));
    }
    Ok(())
}

async fn clear_snapshot(tx: &mut Transaction<'_, Postgres>, period_id: i64) -> Result<(), Status> {
    sqlx::query("DELETE FROM accounting_period_balances WHERE period_id = $1")
        .bind(period_id)
        .execute(&mut **tx)
        .await
        .map_err(db)?;
    sqlx::query("DELETE FROM accounting_period_denomination_balances WHERE period_id = $1")
        .bind(period_id)
        .execute(&mut **tx)
        .await
        .map_err(db)?;
    Ok(())
}

pub(super) async fn reopen_children(
    tx: &mut Transaction<'_, Postgres>,
    year_id: i64,
    actor: Uuid,
) -> Result<(), Status> {
    let ids = sqlx::query_scalar::<_, i64>(
        "SELECT id FROM accounting_periods WHERE financial_year_id = $1 ORDER BY period_start DESC",
    )
    .bind(year_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(db)?;
    if !ids.is_empty() {
        let annual = lifecycle::load_period(&mut **tx, year_id).await?;
        let relations =
            crate::modules::accounting::relations::resolve_accounting_relations_in_transaction(
                tx,
                &annual.profile_name,
            )
            .await?;
        for id in ids {
            super::revaluation::reverse_on_reopen(tx, &relations, id, actor).await?;
            clear_snapshot(tx, id).await?;
        }
    }
    sqlx::query("UPDATE accounting_periods SET status = 'open', closed_at = NULL, closed_by = NULL, denomination_balances_frozen = FALSE, updated_at = CURRENT_TIMESTAMP WHERE financial_year_id = $1")
        .bind(year_id).execute(&mut **tx).await.map_err(db)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use jiff::civil::date;

    #[test]
    fn internal_ranges_are_consecutive_and_stay_inside_the_year() {
        let next = date(2026, 2, 1);
        let end = date(2026, 12, 31);
        assert!(validate_range(next, date(2026, 2, 28), next, end).is_ok());
        assert!(validate_range(date(2026, 1, 31), date(2026, 2, 28), next, end).is_err());
        assert!(validate_range(date(2026, 2, 2), date(2026, 2, 28), next, end).is_err());
        assert!(validate_range(next, date(2027, 1, 1), next, end).is_err());
    }
}
