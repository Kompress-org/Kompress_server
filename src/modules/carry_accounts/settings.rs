use crate::capabilities::contracts::RowPhase;
use crate::column_types::stored_decimal::StoredDecimal;
use crate::modules::accounting::AccountNumber;
use crate::modules::accounting::accounts::tracking::{
    load_account_numbers, resolve_account_tracking_relation,
};
use crate::modules::accounting::periods::{
    PeriodStatus,
    balance_carry_forward::{PeriodContext, load_period_context},
    lifecycle,
};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sqlx::error::BoxDynError;
use sqlx::postgres::PgValueRef;
use sqlx::{Decode, Postgres, Transaction};
use std::collections::BTreeMap;
use tonic::Status;
use uuid::Uuid;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub(super) struct Settings {
    pub id: i64,
    pub target: i64,
    pub source: i64,
    pub closing: i64,
    pub opening: i64,
    pub closing_number: String,
    pub opening_number: String,
    pub level: usize,
    pub allow_partial_roots: bool,
    pub closing_rules: Vec<super::selection::Rule>,
    pub rate: Option<Decimal>,
    pub reason: Option<String>,
    pub rules: BTreeMap<String, String>,
}

// Keep invalid stored rates from preempting the settings and account checks.
#[derive(Debug)]
struct ConversionRate(Result<StoredDecimal, BoxDynError>);

impl<'r> Decode<'r, Postgres> for ConversionRate {
    fn decode(value: PgValueRef<'r>) -> Result<Self, BoxDynError> {
        Ok(Self(StoredDecimal::decode(value)))
    }
}

pub(super) async fn load(
    tx: &mut Transaction<'_, Postgres>,
    target: &PeriodContext,
) -> Result<Option<Settings>, Status> {
    let rows = sqlx::query!(
        r#"SELECT id, target_period_id, closing_account, opening_account, root_level, allow_partial_roots,
                  conversion_rate AS "conversion_rate?: ConversionRate", conversion_reason
           FROM carry_account_settings WHERE schema_id = $1 AND NOT deleted ORDER BY id"#,
        target.schema_id,
    ).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    if rows.len() > 1 {
        return Err(Status::invalid_argument(
            "Only one carry setting is allowed per target period",
        ));
    }
    let Some(row) = rows.into_iter().next() else {
        let orphan_rules: bool = sqlx::query_scalar!(
            r#"SELECT EXISTS (SELECT 1 FROM carry_account_rules WHERE schema_id = $1 AND NOT deleted)
                   OR EXISTS (SELECT 1 FROM carry_account_closing_rules WHERE schema_id = $1 AND NOT deleted) AS "exists!""#,
            target.schema_id,
        ).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
        if orphan_rules {
            return Err(Status::invalid_argument(
                "Remove carry rules before their settings",
            ));
        }
        return Ok(None);
    };
    let source = target
        .previous_period_id
        .ok_or_else(|| Status::invalid_argument("Year carry requires a previous period"))?;
    let previous = load_period_context(tx, source).await?;
    let id: i64 = row.id;
    let period: i64 = row.target_period_id;
    if period != target.id {
        return Err(Status::invalid_argument(
            "Carry settings must target this profile's annual period",
        ));
    }
    let level: i32 = row.root_level;
    if !(1..=32).contains(&level) {
        return Err(Status::invalid_argument(
            "Root level must be between 1 and 32",
        ));
    }
    let closing = row.closing_account;
    let opening = row.opening_account;
    let account_number = |map: &BTreeMap<i64, AccountNumber>, id: i64| {
        map.get(&id).map(ToString::to_string).ok_or_else(|| {
            Status::invalid_argument(
                "Carry control account must belong to the correct year's profile",
            )
        })
    };
    let old_tracking = resolve_account_tracking_relation(&mut **tx, &previous.profile_name).await?;
    let new_tracking = resolve_account_tracking_relation(&mut **tx, &target.profile_name).await?;
    let old = load_account_numbers(&mut **tx, &old_tracking).await?;
    let new = load_account_numbers(&mut **tx, &new_tracking).await?;
    let closing_number = account_number(&old, closing)?;
    let opening_number = account_number(&new, opening)?;
    for (table, account, currency) in [
        (old_tracking.table(), closing, previous.currency.as_str()),
        (new_tracking.table(), opening, target.currency.as_str()),
    ] {
        let denomination: String = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT denomination_currency FROM {table} WHERE id = $1 AND NOT deleted"
        )))
        .bind(account)
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        if denomination != currency {
            return Err(Status::invalid_argument(
                "Carry control accounts must use their year's accounting currency",
            ));
        }
    }
    let rate = row.conversion_rate
        .map(|rate| rate.0.map(|value| value.0))
        .transpose()
        .map_err(|source| crate::error::internal(sqlx::Error::ColumnDecode {
            index: "\"conversion_rate\"".into(),
            source,
        }))?;
    let reason: Option<String> = row.conversion_reason;
    if previous.currency == target.currency {
        if rate.is_some() {
            return Err(Status::invalid_argument(
                "Same-currency carry needs no conversion rate",
            ));
        }
    } else if rate.is_none_or(|r| r <= Decimal::ZERO)
        || reason.as_ref().is_none_or(|r| r.trim().is_empty())
    {
        return Err(Status::invalid_argument(
            "Currency change requires a positive conversion rate and reason",
        ));
    }
    let rows = sqlx::query!("SELECT settings_id, source_root, target_root FROM carry_account_rules WHERE schema_id = $1 AND NOT deleted ORDER BY id", target.schema_id).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    let mut rules = BTreeMap::new();
    for rule in rows {
        if rule.settings_id != id {
            return Err(Status::invalid_argument(
                "Rule must reference this profile's carry settings",
            ));
        }
        let source = rule.source_root;
        let target = rule.target_root;
        for number in [&source, &target] {
            AccountNumber::parse(number).map_err(Status::invalid_argument)?;
        }
        if source.len() < level as usize {
            return Err(Status::invalid_argument(
                "A rule must map a root or one of its sub-accounts",
            ));
        }
        if rules.insert(source, target).is_some() {
            return Err(Status::invalid_argument(
                "An account may have only one carry rule",
            ));
        }
    }
    let allow_partial_roots = row.allow_partial_roots;
    let closing_rules = super::selection::load(tx, target.schema_id, id, level as usize, allow_partial_roots).await?;
    Ok(Some(Settings {
        id,
        target: period,
        source,
        closing,
        opening,
        closing_number,
        opening_number,
        level: level as usize,
        allow_partial_roots,
        closing_rules,
        rate,
        reason,
        rules,
    }))
}

pub(super) async fn year(
    tx: &mut Transaction<'_, Postgres>,
    schema: i64,
) -> Result<PeriodContext, Status> {
    let id: i64 = sqlx::query_scalar!(
        "SELECT id FROM periods WHERE schema_id = $1 AND financial_year_id IS NULL",
        schema,
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(crate::error::internal)?
    .ok_or_else(|| {
        Status::failed_precondition("Configure the financial year before carry settings")
    })?;
    load_period_context(tx, id).await
}

pub(super) async fn row(
    tx: &mut Transaction<'_, Postgres>,
    phase: RowPhase,
    table: &str,
    schema: i64,
    actor: Option<Uuid>,
) -> Result<(), Status> {
    let target = year(tx, schema).await?;
    if phase == RowPhase::BeforeWrite {
        if let Some(source) = target.previous_period_id {
            let source = load_period_context(tx, source).await?;
            lifecycle::lock_schema_periods_exclusive(tx, source.schema_id).await?;
            lifecycle::ensure_profile_unapproved(tx, source.schema_id, "reconfigured").await?;
        }
        lifecycle::lock_schema_periods_exclusive(tx, schema).await?;
        lifecycle::ensure_profile_unapproved(tx, schema, "reconfigured").await?;
        if year(tx, schema).await?.previous_period_id != target.previous_period_id {
            return Err(Status::aborted(
                "The predecessor changed; retry the carry settings change",
            ));
        }
        crate::modules::accounting::periods::closing::ensure_openings_mutable(tx, target.id)
            .await?;
        if target.status != PeriodStatus::Open {
            return Err(Status::failed_precondition("Opening period is closed"));
        }
        return Ok(());
    }
    if table == "carry_account_settings" {
        let rules = sqlx::query!(
            "SELECT settings.allow_partial_roots, settings.root_level, rule.account_number
             FROM carry_account_settings settings
             JOIN carry_account_closing_rules rule ON rule.settings_id = settings.id AND NOT rule.deleted
             WHERE settings.schema_id = $1 AND NOT settings.deleted",
            schema,
        ).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
        if rules.iter().any(|rule| {
            !rule.allow_partial_roots && rule.account_number.as_ref().is_some_and(|number| number.len() > rule.root_level.max(0) as usize)
        }) {
            return Err(Status::failed_precondition("Remove the sub-account rules first"));
        }
    }
    let settings = load(tx, &target).await?;
    if let Some(source) = target.previous_period_id {
        let source = load_period_context(tx, source).await?;
        if source.status == PeriodStatus::Closed {
            let actor = actor
                .ok_or_else(|| Status::failed_precondition("Carry changes require an actor"))?;
            super::engine::refresh(tx, &source, &target, settings.as_ref(), actor).await?;
        }
    }
    Ok(())
}
