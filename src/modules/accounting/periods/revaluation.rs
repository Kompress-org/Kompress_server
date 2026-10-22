use common::field_type::{AccountingField, FieldType};
use super::PeriodStatus;
use crate::catalog::shared::schema_qualifier::quote_identifier as quote;
use std::collections::{BTreeMap, BTreeSet};

use common::proto::komp_ac::table_definition::MoneyRounding;
use jiff::civil::Date;
use jiff_sqlx::ToSqlx;
use prost_types::{Value, value::Kind};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sqlx::{Postgres, Row, Transaction};
use tonic::Status;
use uuid::Uuid;

use crate::catalog::shared::row_data::PhysicalRow;
use crate::column_types::money::{
    IsoMoney, format_decimal, money_from_decimal, money_text,
};
use crate::currency_conversion::{
    ClosingRatePolicy, ConversionContext, ConversionPurpose, ConversionRequest, ConversionTarget,
};
use crate::modules::accounting::accounts::tracking::{
    load_account_paths, resolve_account_path_id, resolve_account_tracking_relation,
};
use crate::modules::accounting::relations::AccountingRelations;

pub(crate) const CONFIG_TYPES: [AccountingField; 7] = [
    AccountingField::AccountCurrency,
    AccountingField::RevaluationAdjustment,
    AccountingField::RevaluationGain,
    AccountingField::RevaluationLoss,
    AccountingField::RevaluationPolicy,
    AccountingField::RevaluationSource,
    AccountingField::RevaluationPeriod,
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RevaluationMode {
    Manual,
    Automatic,
    NotApplicable,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum RevaluationPolicy {
    Official,
    SavedCustom,
}

impl RevaluationPolicy {
    fn parse(value: &str) -> Result<Self, Status> {
        Self::deserialize(serde::de::value::StrDeserializer::<serde::de::value::Error>::new(value))
            .map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-69f7f97db84f"))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum RevaluationPeriod {
    #[serde(rename = "")]
    Unspecified,
    Year,
    Period,
}

impl RevaluationPeriod {
    fn parse(value: &str) -> Result<Self, Status> {
        Self::deserialize(serde::de::value::StrDeserializer::<serde::de::value::Error>::new(value))
            .map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-80ae0fac1811"))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Rule {
    pub account: String,
    pub currency: String,
    pub adjustment_account: String,
    pub gain_account: String,
    pub loss_account: String,
    pub policy: RevaluationPolicy,
    pub rate_source: String,
    pub period: RevaluationPeriod,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Valuation {
    pub rule: Rule,
    pub quantity: String,
    pub book_currency: String,
    pub previous_book_value: String,
    pub closing_value: String,
    pub difference: String,
    pub basis_date: String,
    pub rate_date: String,
    pub rate_source: String,
    pub accounting_units: String,
    pub foreign_units: String,
    #[serde(with = "common::money::rounding_serde")]
    pub rounding: MoneyRounding,
    pub rate_evidence: serde_json::Value,
}

fn db(error: sqlx::Error) -> Status {
    crate::error::internal(format!("Revaluation failed: {error}"))
}

pub(crate) async fn config_columns(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
) -> Result<std::collections::HashMap<FieldType, String>, Status> {
    let rows = sqlx::query(
        "SELECT field_type, physical_name FROM table_definition_columns WHERE table_definition_id = $1 AND LOWER(field_type) = ANY($2)",
    )
    .bind(table_id)
    .bind(CONFIG_TYPES.map(|kind| kind.to_string()).to_vec())
    .fetch_all(&mut **tx)
    .await
    .map_err(db)?;
    let mut columns = std::collections::HashMap::new();
    for row in rows {
        let kind = crate::table_definition::models::read_field_type(&row, "field_type")?;
        let physical: String = row.try_get("physical_name").map_err(db)?;
        if columns.insert(kind.clone(), physical).is_some() {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-c52e39f20133",
                &[("v0", format!("{}", kind))],
            ));
        }
    }
    Ok(columns)
}

pub(crate) async fn input_currency(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    data: &mut PhysicalRow<Value>,
    fallback: &str,
) -> Result<String, Status> {
    let columns = config_columns(tx, table_id).await?;
    let currency = match columns
        .get(&FieldType::Accounting(AccountingField::AccountCurrency))
        .and_then(|column| data.get(column))
        .and_then(|value| value.kind.as_ref())
    {
        None | Some(Kind::NullValue(_)) => fallback.to_string(),
        Some(Kind::StringValue(value)) if value.is_empty() => fallback.to_string(),
        Some(Kind::StringValue(value)) => value.clone(),
        _ => {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-21a7d0868413",
            ));
        }
    };
    let currency = crate::column_types::money::normalize_currency_code(&currency)?;
    if let Some(column) = columns.get(&FieldType::Accounting(AccountingField::AccountCurrency)) {
        data.insert(
            column.clone(),
            Value {
                kind: Some(Kind::StringValue(currency.clone())),
            },
        );
    }
    Ok(currency)
}

pub(crate) async fn guard_config_creation(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    table_id: i64,
    data: &PhysicalRow<Value>,
) -> Result<(), Status> {
    let columns = config_columns(tx, table_id).await?;
    let configured = columns.iter().any(|(kind, column)| {
        *kind != FieldType::Accounting(AccountingField::AccountCurrency)
            && data
                .get(column)
                .and_then(|value| value.kind.as_ref())
                .is_some_and(|value| matches!(value, Kind::StringValue(value) if !value.is_empty()))
    });
    if configured {
        super::lifecycle::ensure_profile_unapproved(tx, schema_id, "reconfigured").await?;
        let closed = sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (SELECT 1 FROM accounting_periods WHERE schema_id = $1 AND status = 'closed')",
        )
        .bind(schema_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(db)?;
        if closed {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-494175a2096f",
            ));
        }
    }
    Ok(())
}

pub(crate) async fn ensure_account_not_configured(
    tx: &mut Transaction<'_, Postgres>,
    profile: &str,
    account_id: i64,
) -> Result<(), Status> {
    let relations =
        crate::modules::accounting::relations::resolve_accounting_relations_in_transaction(
            tx, profile,
        )
        .await?;
    super::lifecycle::lock_schema_periods_exclusive(tx, relations.schema_id()).await?;
    let rules = crate::catalog::shared::schema_qualifier::qualify_table_name_for_data(
        &mut **tx,
        profile,
        super::revaluation_setup::TABLE,
    )
    .await?;
    let referenced = sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(format!(
        r#"SELECT EXISTS (
               SELECT 1
               FROM {} rules
               WHERE deleted = FALSE
                 AND $1 IN (account, adjustment_account, gain_account, loss_account)
           )"#,
        rules,
    )))
    .bind(account_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(db)?;
    if referenced {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-881a71abea08",
        ));
    }
    Ok(())
}

async fn rules_table_schema(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
) -> Result<Option<i64>, Status> {
    sqlx::query_scalar::<_, i64>(
        r#"SELECT schema_id
           FROM table_definitions
           WHERE id = $1
             AND table_name = $2
             AND table_kind = 'system'"#,
    )
    .bind(table_id)
    .bind(super::revaluation_setup::TABLE)
    .fetch_optional(&mut **tx)
    .await
    .map_err(db)
}

async fn guard_rules_mutation(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
) -> Result<(), Status> {
    super::lifecycle::lock_schema_periods_exclusive(tx, schema_id).await?;
    super::lifecycle::ensure_profile_unapproved(tx, schema_id, "reconfigured").await?;
    let closed = sqlx::query_scalar::<_, bool>("SELECT EXISTS (SELECT 1 FROM accounting_periods WHERE schema_id = $1 AND status = 'closed')")
        .bind(schema_id).fetch_one(&mut **tx).await.map_err(db)?;
    if closed {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-e733145f3c7f",
        ));
    }
    Ok(())
}

pub(crate) async fn guard_rule_delete(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
) -> Result<(), Status> {
    if rules_table_schema(tx, table_id).await?.is_some() {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-418d623d8d33",
        ));
    }
    Ok(())
}

pub(crate) async fn guard_config_edit(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    previous: &PhysicalRow<String>,
    next: &PhysicalRow<Value>,
) -> Result<(), Status> {
    if let Some(schema_id) = rules_table_schema(tx, table_id).await? {
        guard_rules_mutation(tx, schema_id).await?;
        let previous_account = previous
            .get("account")
            .map(String::as_str)
            .unwrap_or_default();
        if next
            .get("account")
            .is_some_and(|value| config_link(value).as_deref() != Some(previous_account))
        {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-c31213e87e4f",
            ));
        }
        let old = previous
            .get("adjustment_account")
            .map(String::as_str)
            .unwrap_or_default();
        let changes_mapping = next
            .get("adjustment_account")
            .is_some_and(|value| config_link(value).as_deref() != Some(old))
            || next
                .get("mode")
                .is_some_and(|value| config_text(Some(value)) != Some("automatic"));
        if !old.is_empty() && changes_mapping {
            let id = old
                .parse::<i64>()
                .map_err(|_| crate::error::internal("Invalid stored adjustment account link"))?;
            let profile = sqlx::query_scalar::<_, String>("SELECT name FROM schemas WHERE id = $1")
                .bind(schema_id)
                .fetch_one(&mut **tx)
                .await
                .map_err(db)?;
            let tracking = resolve_account_tracking_relation(&mut **tx, &profile).await?;
            let paths = load_account_paths(&mut **tx, &tracking).await?;
            let path = paths
                .get(&id)
                .ok_or_else(|| crate::error::internal("Adjustment account is missing"))?
                .join("/");
            ensure_adjustment_empty(tx, schema_id, &path).await?;
        }
        return Ok(());
    }
    let columns = config_columns(tx, table_id).await?;
    let config_changed = columns.values().any(|column| {
        next.get(column).is_some_and(|value| {
            Some(previous.get(column).map(String::as_str).unwrap_or_default())
                != config_text(Some(value))
        })
    });
    if !config_changed {
        return Ok(());
    }
    let schema_id = sqlx::query_scalar::<_, i64>(
        "SELECT schema_id FROM profile_account_definitions WHERE table_definition_id = $1",
    )
    .bind(table_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(db)?
    .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-aa2931a9da2f"))?;
    super::lifecycle::lock_schema_periods_exclusive(tx, schema_id).await?;
    super::lifecycle::ensure_profile_unapproved(tx, schema_id, "reconfigured").await?;
    let closed = sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS (SELECT 1 FROM accounting_periods WHERE schema_id = $1 AND status = 'closed')",
    )
    .bind(schema_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(db)?;
    if closed {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-7a30fe778bcf",
        ));
    }
    if let Some(column) = columns.get(&FieldType::Accounting(AccountingField::RevaluationAdjustment)) {
        let old = previous.get(column).map(String::as_str).unwrap_or_default();
        let new = next
            .get(column)
            .map(|value| config_text(Some(value)).unwrap_or_default())
            .unwrap_or(old);
        if !old.is_empty() && old != new {
            ensure_adjustment_empty(tx, schema_id, old).await?;
        }
    }
    Ok(())
}

async fn ensure_adjustment_empty(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    account: &str,
) -> Result<(), Status> {
    let profile = sqlx::query_scalar::<_, String>("SELECT name FROM schemas WHERE id = $1")
        .bind(schema_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(db)?;
    let relations =
        crate::modules::accounting::relations::resolve_accounting_relations_in_transaction(
            tx, &profile,
        )
        .await?;
    let currency =
        crate::modules::accounting::relations::accounting_currency(tx, &relations).await?;
    let path = crate::modules::accounting::AccountPath::parse(account)
        .map_err(Status::invalid_argument)?;
    let id = resolve_account_path_id(tx, &relations, &path, &currency).await?;
    let tracking = resolve_account_tracking_relation(&mut **tx, &profile).await?;
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT total FROM {} WHERE id = $1",
        tracking.table()
    )))
    .bind(id)
    .fetch_one(&mut **tx)
    .await
    .map_err(db)?;
    let mut balance = crate::column_types::stored_money::read_money(&row, "total", &currency)?;
    let first = sqlx::query("SELECT id, period_start, period_end, previous_period_id FROM accounting_periods WHERE schema_id = $1 AND financial_year_id IS NULL ORDER BY period_start LIMIT 1")
        .bind(schema_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(db)?;
    if let Some(first) = first {
        let previous: Option<i64> = first.try_get("previous_period_id").map_err(db)?;
        if previous.is_some() {
            let balances = super::balances::calculate_period_balances(
                tx,
                &relations,
                first.try_get("id").map_err(db)?,
                schema_id,
                first
                    .try_get::<jiff_sqlx::Date, _>("period_start")
                    .map_err(db)?
                    .to_jiff(),
                first
                    .try_get::<jiff_sqlx::Date, _>("period_end")
                    .map_err(db)?
                    .to_jiff(),
                previous,
                &currency,
                super::balances::JournalScope::Posted,
            )
            .await?;
            if let Some(row) = balances
                .balances
                .iter()
                .find(|row| row.account_segments.as_slice() == path.segments())
            {
                balance = balance.add(row.opening).map_err(crate::error::money)?;
            }
        }
    }
    if !balance.is_zero() {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-6f7bb97c3d0d",
        ));
    }
    Ok(())
}

fn config_link(value: &Value) -> Option<String> {
    match value.kind.as_ref() {
        None | Some(Kind::NullValue(_)) => Some(String::new()),
        Some(Kind::StringValue(value)) => Some(value.clone()),
        Some(Kind::NumberValue(value)) if value.is_finite() && value.fract() == 0.0 => {
            Some(format!("{value:.0}"))
        }
        _ => None,
    }
}

fn config_text(value: Option<&Value>) -> Option<&str> {
    match value.and_then(|value| value.kind.as_ref()) {
        None | Some(Kind::NullValue(_)) => Some(""),
        Some(Kind::StringValue(value)) => Some(value),
        _ => None,
    }
}

pub(crate) async fn guard_config_removal(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    physical_names: &[&str],
) -> Result<(), Status> {
    let columns = config_columns(tx, table_id).await?;
    if !columns
        .values()
        .any(|column| physical_names.contains(&column.as_str()))
    {
        return Ok(());
    }
    let profile = sqlx::query_as::<_, (i64, String)>("SELECT s.id, s.name FROM schemas s JOIN profile_account_definitions a ON a.schema_id = s.id WHERE a.table_definition_id = $1")
        .bind(table_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(db)?;
    super::lifecycle::lock_schema_periods_exclusive(tx, profile.0).await?;
    super::lifecycle::ensure_profile_unapproved(tx, profile.0, "reconfigured").await?;
    let closed = sqlx::query_scalar::<_, bool>("SELECT EXISTS (SELECT 1 FROM accounting_periods WHERE schema_id = $1 AND status = 'closed')")
        .bind(profile.0).fetch_one(&mut **tx).await.map_err(db)?;
    let relations =
        crate::modules::accounting::relations::resolve_accounting_relations_in_transaction(
            tx, &profile.1,
        )
        .await?;
    let currency =
        crate::modules::accounting::relations::accounting_currency(tx, &relations).await?;
    if closed
        || !load_rules(tx, &relations, &currency, false)
            .await?
            .is_empty()
    {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-98795cc635e2",
        ));
    }
    Ok(())
}

pub(crate) async fn validate_catalogue(
    tx: &mut Transaction<'_, Postgres>,
    profile: &str,
    table_id: i64,
) -> Result<(), Status> {
    if let Some(schema_id) = rules_table_schema(tx, table_id).await? {
        guard_rules_mutation(tx, schema_id).await?;
        let relations =
            crate::modules::accounting::relations::resolve_accounting_relations_in_transaction(
                tx, profile,
            )
            .await?;
        let currency =
            crate::modules::accounting::relations::accounting_currency(tx, &relations).await?;
        load_rules(tx, &relations, &currency, false).await?;
        return Ok(());
    }
    let schema_id = sqlx::query_scalar::<_, i64>(
        "SELECT schema_id FROM profile_account_definitions WHERE table_definition_id = $1",
    )
    .bind(table_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(db)?;
    let Some(schema_id) = schema_id else {
        if !config_columns(tx, table_id).await?.is_empty() {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-aa2931a9da2f",
            ));
        }
        return Ok(());
    };
    let columns = config_columns(tx, table_id).await?;
    let metadata = sqlx::query_as::<_, (String, String)>(
        r#"SELECT definition.table_name, account_column.physical_name
           FROM profile_account_definitions account_catalogue
           JOIN table_definitions definition
             ON definition.id = account_catalogue.table_definition_id
           JOIN table_definition_columns account_column
             ON account_column.id = account_catalogue.account_column_id
           WHERE account_catalogue.table_definition_id = $1"#,
    )
    .bind(table_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(db)?;
    let tracking = resolve_account_tracking_relation(&mut **tx, profile).await?;
    let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"SELECT to_jsonb(source) AS settings, ledger.denomination_currency
           FROM {}.{} source
           JOIN {} ledger
             ON ledger.id = source.{}
           WHERE source.deleted = FALSE"#,
        quote(profile),
        quote(&metadata.0),
        tracking.table(),
        quote(&metadata.1),
    )))
    .fetch_all(&mut **tx)
    .await
    .map_err(db)?;
    for row in rows {
        let settings: serde_json::Value = row.try_get("settings").map_err(db)?;
        let currency: String = row.try_get("denomination_currency").map_err(db)?;
        for (kind, column) in &columns {
            let value = settings
                .get(column)
                .and_then(serde_json::Value::as_str)
                .unwrap_or_default();
            if *kind == FieldType::Accounting(AccountingField::AccountCurrency) {
                if !value.is_empty() && value != currency {
                    return Err(crate::i18n::status(
                        tonic::Code::FailedPrecondition,
                        "server-f26ac57e8377",
                    ));
                }
            }
        }
    }
    super::lifecycle::lock_schema_periods_exclusive(tx, schema_id).await?;
    let relations =
        crate::modules::accounting::relations::resolve_accounting_relations_in_transaction(
            tx, profile,
        )
        .await?;
    let currency =
        crate::modules::accounting::relations::accounting_currency(tx, &relations).await?;
    load_rules(tx, &relations, &currency, false).await?;
    Ok(())
}

async fn load_rules(
    tx: &mut Transaction<'_, Postgres>,
    relations: &AccountingRelations,
    book_currency: &str,
    require_complete: bool,
) -> Result<Vec<Rule>, Status> {
    let tracking = resolve_account_tracking_relation(&mut **tx, relations.profile_name()).await?;
    let paths = load_account_paths(&mut **tx, &tracking).await?;
    let rules = crate::catalog::shared::schema_qualifier::qualify_table_name_for_data(
        &mut **tx,
        relations.profile_name(),
        super::revaluation_setup::TABLE,
    )
    .await?;
    let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"SELECT ledger.id AS account_id,
                  ledger.denomination_currency,
                  COALESCE(to_jsonb(settings), 'null'::jsonb) AS settings
           FROM {ledger} ledger
           LEFT JOIN {rules} settings
             ON settings.account = ledger.id
            AND settings.deleted = FALSE
           WHERE ledger.deleted = FALSE
           ORDER BY ledger.id, settings.id"#,
        rules = rules,
        ledger = tracking.table(),
    )))
    .fetch_all(&mut **tx)
    .await
    .map_err(db)?;
    let mut rules = Vec::new();
    let mut seen = BTreeSet::new();
    let mut adjustment_accounts = BTreeSet::new();
    let mut missing = Vec::new();
    for row in rows {
        let id: i64 = row.try_get("account_id").map_err(db)?;
        if !seen.insert(id) {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-0fda8e3228d4",
            ));
        }
        let currency: String = row.try_get("denomination_currency").map_err(db)?;
        let settings: serde_json::Value = row.try_get("settings").map_err(db)?;
        let segments = paths
            .get(&id)
            .ok_or_else(|| crate::error::internal("Account path is missing"))?;
        let account = segments.join("/");
        if settings.is_null() {
            if currency != book_currency {
                missing.push(account);
            }
            continue;
        }
        if currency == book_currency {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-0fcb13eef7c7",
                &[("v0", format!("{}", account))],
            ));
        }
        let value = |column: &str| -> Result<String, Status> {
            match settings.get(column) {
                None | Some(serde_json::Value::Null) => Ok(String::new()),
                Some(serde_json::Value::String(value)) => Ok(value.clone()),
                _ => Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-f392198c4c52",
                    &[("v0", format!("{}", column))],
                )),
            }
        };
        let mode = value("mode")?;
        let reason = value("reason")?;
        let mode = validate_mode(&mode, &reason)?;
        if mode != RevaluationMode::Automatic {
            if [
                "adjustment_account",
                "gain_account",
                "loss_account",
                "policy",
                "rate_source",
                "period",
            ]
            .iter()
            .any(|column| {
                settings
                    .get(column)
                    .is_some_and(|value| !value.is_null() && value.as_str() != Some(""))
            }) {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-c6d344a4b5f9",
                    &[("v0", format!("{}", account))],
                ));
            }
            continue;
        }
        let linked_path = |column: &str| -> Result<String, Status> {
            let id = settings
                .get(column)
                .and_then(serde_json::Value::as_i64)
                .ok_or_else(|| {
                    crate::i18n::status_args(
                        tonic::Code::InvalidArgument,
                        "server-extra-303a4cbfec4c",
                        &[
                            ("v0", format!("{}", account)),
                            ("v1", format!("{}", column)),
                        ],
                    )
                })?;
            paths.get(&id).map(|path| path.join("/")).ok_or_else(|| {
                crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-83e2976179e6",
                    &[
                        ("v0", format!("{}", account)),
                        ("v1", format!("{}", column)),
                    ],
                )
            })
        };
        let rule = Rule {
            account: account.clone(),
            currency,
            adjustment_account: linked_path("adjustment_account")?,
            gain_account: linked_path("gain_account")?,
            loss_account: linked_path("loss_account")?,
            policy: RevaluationPolicy::parse(&value("policy")?)?,
            rate_source: value("rate_source")?,
            period: RevaluationPeriod::parse(&value("period")?)?,
        };
        validate_rule(&rule, book_currency)?;
        if !adjustment_accounts.insert(rule.adjustment_account.clone()) {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-fdc899ec88cf",
            ));
        }
        if paths
            .values()
            .any(|path| path.len() > segments.len() && path.starts_with(segments))
        {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-8533f804ef51",
            ));
        }
        for account in [
            &rule.adjustment_account,
            &rule.gain_account,
            &rule.loss_account,
        ] {
            let path = crate::modules::accounting::AccountPath::parse(account)
                .map_err(Status::invalid_argument)?;
            resolve_account_path_id(tx, relations, &path, book_currency).await?;
            if paths.values().any(|candidate| {
                candidate.len() > path.segments().len() && candidate.starts_with(path.segments())
            }) {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-df4eea0243e8",
                ));
            }
        }
        if !rule.rate_source.is_empty() {
            crate::currency_conversion::validate_source(
                tx,
                relations.profile_name(),
                &rule.rate_source,
            )
            .await?;
        }
        rules.push(rule);
    }
    if require_complete && !missing.is_empty() {
        return Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            "server-template-dd9b14293c7d",
            &[("v0", format!("{}", missing.join(", ")))],
        ));
    }
    for rule in &rules {
        if adjustment_accounts.contains(&rule.gain_account)
            || adjustment_accounts.contains(&rule.loss_account)
        {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-80e153981311",
            ));
        }
    }
    Ok(rules)
}

fn validate_mode(mode: &str, reason: &str) -> Result<RevaluationMode, Status> {
    match mode {
        "manual" => Ok(RevaluationMode::Manual),
        "automatic" => Ok(RevaluationMode::Automatic),
        "not_applicable" if !reason.trim().is_empty() => Ok(RevaluationMode::NotApplicable),
        "not_applicable" => Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-4486813d063a",
        )),
        _ => Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-d53c47a697d7",
        )),
    }
}

fn validate_rule(rule: &Rule, book_currency: &str) -> Result<(), Status> {
    if rule.currency == book_currency {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-ffe8fef4501f",
        ));
    }
    if rule.adjustment_account.is_empty()
        || rule.gain_account.is_empty()
        || rule.loss_account.is_empty()
    {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-dc6bfc6994e3",
        ));
    }
    if rule.adjustment_account == rule.gain_account
        || rule.adjustment_account == rule.loss_account
        || rule.gain_account == rule.loss_account
    {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-7f59e19680bf",
        ));
    }
    Ok(())
}

pub(crate) async fn calculate(
    tx: &mut Transaction<'_, Postgres>,
    relations: &AccountingRelations,
    period_id: i64,
    start: Date,
    end: Date,
    previous: Option<i64>,
    currency: &str,
    actor: Option<Uuid>,
) -> Result<Vec<Valuation>, Status> {
    let (period_type, financial_year_id) = sqlx::query_as::<_, (String, Option<i64>)>(
        "SELECT period_type, financial_year_id FROM accounting_periods WHERE id = $1",
    )
    .bind(period_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(db)?;
    let period_type = super::lifecycle::parse_stored_period_type(&period_type)?;
    let rules = load_rules(tx, relations, currency, true)
        .await?
        .into_iter()
        .filter(|rule| {
            rule.period == RevaluationPeriod::Period
                || (financial_year_id.is_none()
                    && period_type
                        == common::proto::komp_ac::accounting::AccountingPeriodType::Year)
        })
        .collect::<Vec<_>>();
    if rules.is_empty() {
        return Ok(Vec::new());
    }
    let balances = super::balances::calculate_period_balances(
        tx,
        relations,
        period_id,
        relations.schema_id(),
        start,
        end,
        previous,
        currency,
        super::balances::JournalScope::Posted,
    )
    .await?;
    let book: BTreeMap<_, _> = balances
        .balances
        .into_iter()
        .map(|row| (row.account_segments.join("/"), row.closing))
        .collect();
    let quantities: BTreeMap<_, _> = balances
        .denomination_balances
        .into_iter()
        .map(|row| (row.account_segments.join("/"), row.closing))
        .collect();
    let zero_book =
        money_from_decimal(Decimal::ZERO, currency).map_err(Status::invalid_argument)?;
    let mut valuations = Vec::new();
    for rule in rules {
        let quantity = quantities.get(&rule.account).copied().unwrap_or(
            money_from_decimal(Decimal::ZERO, &rule.currency).map_err(Status::invalid_argument)?,
        );
        let previous_book = book
            .get(&rule.account)
            .copied()
            .unwrap_or(zero_book)
            .add(*book.get(&rule.adjustment_account).unwrap_or(&zero_book))
            .map_err(crate::error::money)?;
        let mut valuation = Valuation {
            quantity: money_text(&quantity),
            book_currency: currency.to_string(),
            previous_book_value: money_text(&previous_book),
            closing_value: "0".into(),
            difference: "0".into(),
            basis_date: end.to_string(),
            rate_date: String::new(),
            rate_source: String::new(),
            accounting_units: String::new(),
            foreign_units: String::new(),
            rounding: MoneyRounding::HalfUp,
            rate_evidence: serde_json::Value::Null,
            rule,
        };
        let closing = if quantity.is_zero() {
            zero_book
        } else {
            let request = ConversionRequest {
                profile_name: relations.profile_name().to_string(),
                original: quantity,
                target_currency: zero_book.currency(),
                basis_date: end,
                rounding: MoneyRounding::HalfUp,
                purpose: closing_conversion_purpose(&valuation.rule),
                options: None,
            };
            let reference = format!("{period_id}:{}", valuation.rule.account);
            let conversion = if let Some(actor) = actor {
                crate::currency_conversion::convert(
                    tx,
                    &request,
                    ConversionContext {
                        actor,
                        target: ConversionTarget::Operation {
                            name: "accounting_period_close".into(),
                            reference,
                        },
                    },
                )
                .await
                .map(|receipt| receipt.conversion)
            } else {
                crate::currency_conversion::preview(tx, &request).await
            }
            .map_err(|error| {
                Status::new(
                    error.code(),
                    crate::i18n::text_args(
                        "server-detail-6ac2619b5c41",
                        &[
                            ("v0", format!("{}", valuation.rule.account)),
                            ("v1", format!("{}", error.message())),
                        ],
                    ),
                )
            })?;
            valuation.rate_date = conversion
                .details
                .rate_date
                .map(|date| date.to_string())
                .unwrap_or_default();
            valuation.rate_source = conversion.details.source_id.clone();
            valuation.accounting_units = conversion
                .details
                .target_units
                .map(|value| format_decimal(&value))
                .unwrap_or_default();
            valuation.foreign_units = conversion
                .details
                .source_units
                .map(|value| format_decimal(&value))
                .unwrap_or_default();
            valuation.rate_evidence = serde_json::json!({
                "module_id": conversion.module_id,
                "evidence": conversion.details.evidence,
            });
            conversion.converted
        };
        valuation.closing_value = money_text(&closing);
        valuation.difference = money_text(&difference(closing, previous_book)?);
        valuations.push(valuation);
    }
    Ok(valuations)
}

fn closing_conversion_purpose(rule: &Rule) -> ConversionPurpose {
    ConversionPurpose::ClosingValuation {
        policy: match rule.policy {
            RevaluationPolicy::Official => ClosingRatePolicy::Published,
            RevaluationPolicy::SavedCustom => ClosingRatePolicy::Saved,
        },
        source_id: (!rule.rate_source.is_empty()).then(|| rule.rate_source.clone()),
        reason: crate::i18n::text_args(
            "server-detail-0c4a619aebe6",
            &[("v0", format!("{}", rule.account))],
        ),
    }
}

fn difference(closing: IsoMoney, previous: IsoMoney) -> Result<IsoMoney, Status> {
    closing.sub(previous).map_err(crate::error::money)
}

pub(crate) async fn preview(pool: &sqlx::PgPool, period_id: i64) -> Result<String, Status> {
    let mut tx = pool.begin().await.map_err(db)?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .execute(&mut *tx)
        .await
        .map_err(db)?;
    let row = sqlx::query("SELECT schema_id, period_start, period_end, previous_period_id, status FROM accounting_periods WHERE id = $1")
        .bind(period_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db)?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-b7cd3a1f6a68"))?;
    let status: PeriodStatus = row.try_get("status").map_err(db)?;
    if status == PeriodStatus::Closed {
        let evidence = sqlx::query_scalar::<_, serde_json::Value>("SELECT evidence FROM accounting_revaluation_runs WHERE period_id = $1 AND reversed_at IS NULL")
            .bind(period_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(db)?;
        return serde_json::to_string(&evidence.unwrap_or_else(|| serde_json::json!([])))
            .map_err(|error| crate::error::internal(error.to_string()));
    }
    let schema_id: i64 = row.try_get("schema_id").map_err(db)?;
    let profile = sqlx::query_scalar::<_, String>("SELECT name FROM schemas WHERE id = $1")
        .bind(schema_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(db)?;
    let relations =
        crate::modules::accounting::relations::resolve_accounting_relations_in_transaction(
            &mut tx, &profile,
        )
        .await?;
    let currency =
        crate::modules::accounting::relations::accounting_currency(&mut tx, &relations).await?;
    let values = calculate(
        &mut tx,
        &relations,
        period_id,
        row.try_get::<jiff_sqlx::Date, _>("period_start")
            .map_err(db)?
            .to_jiff(),
        row.try_get::<jiff_sqlx::Date, _>("period_end")
            .map_err(db)?
            .to_jiff(),
        row.try_get("previous_period_id").map_err(db)?,
        &currency,
        None,
    )
    .await?;
    serde_json::to_string(&values).map_err(|error| crate::error::internal(error.to_string()))
}

pub(crate) async fn post_close(
    tx: &mut Transaction<'_, Postgres>,
    relations: &AccountingRelations,
    period_id: i64,
    end: Date,
    currency: &str,
    actor: Uuid,
    valuations: &[Valuation],
) -> Result<(), Status> {
    if valuations.is_empty() {
        return Ok(());
    }
    let run_id = sqlx::query_scalar::<_, i64>(
        "INSERT INTO accounting_revaluation_runs (period_id, schema_id, evidence, created_by) VALUES ($1, $2, $3, $4) RETURNING id",
    )
    .bind(period_id)
    .bind(relations.schema_id())
    .bind(
        serde_json::to_value(valuations)
            .map_err(|error| crate::error::internal(error.to_string()))?,
    )
    .bind(actor)
    .fetch_one(&mut **tx)
    .await
    .map_err(db)?;
    let journal = post_adjustments(
        tx, relations, run_id, end, currency, actor, valuations, false,
    )
    .await?;
    sqlx::query("UPDATE accounting_revaluation_runs SET journal_id = $2 WHERE id = $1")
        .bind(run_id)
        .bind(journal)
        .execute(&mut **tx)
        .await
        .map_err(db)?;
    Ok(())
}

pub(crate) async fn reverse_on_reopen(
    tx: &mut Transaction<'_, Postgres>,
    relations: &AccountingRelations,
    period_id: i64,
    actor: Uuid,
) -> Result<(), Status> {
    let row = sqlx::query(
        "SELECT id, evidence, created_by FROM accounting_revaluation_runs WHERE period_id = $1 AND reversed_at IS NULL FOR UPDATE",
    )
    .bind(period_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(db)?;
    let Some(row) = row else {
        return Ok(());
    };
    let run_id: i64 = row.try_get("id").map_err(db)?;
    let valuations: Vec<Valuation> = serde_json::from_value(row.try_get("evidence").map_err(db)?)
        .map_err(|error| {
        crate::error::internal(format!("Invalid revaluation evidence: {error}"))
    })?;
    let journal = if let Some(first) = valuations.first() {
        let end: Date = first.basis_date.parse().map_err(|error| {
            crate::error::internal(format!("Invalid revaluation date: {error}"))
        })?;
        post_adjustments(
            tx,
            relations,
            run_id,
            end,
            &first.book_currency,
            actor,
            &valuations,
            true,
        )
        .await?
    } else {
        None
    };
    sqlx::query("UPDATE accounting_revaluation_runs SET reversed_at = CURRENT_TIMESTAMP, reversal_journal_id = $2, reversed_by = $3 WHERE id = $1")
        .bind(run_id)
        .bind(journal)
        .bind(actor)
        .execute(&mut **tx)
        .await
        .map_err(db)?;
    Ok(())
}

async fn post_adjustments(
    tx: &mut Transaction<'_, Postgres>,
    relations: &AccountingRelations,
    run_id: i64,
    date: Date,
    currency: &str,
    actor: Uuid,
    valuations: &[Valuation],
    reverse: bool,
) -> Result<Option<i64>, Status> {
    let mut lines = Vec::new();
    for valuation in valuations {
        let amount = crate::column_types::money::money_from_strings(
            currency,
            &valuation.difference,
        )
        .map_err(Status::invalid_argument)?;
        if amount.is_zero() {
            continue;
        }
        let gain = amount.is_positive();
        let offset = if gain {
            &valuation.rule.gain_account
        } else {
            &valuation.rule.loss_account
        };
        let adjustment_side = if gain != reverse { "debit" } else { "credit" };
        let offset_side = if gain != reverse { "credit" } else { "debit" };
        for (account, side) in [
            (&valuation.rule.adjustment_account, adjustment_side),
            (offset, offset_side),
        ] {
            let path = crate::modules::accounting::AccountPath::parse(account)
                .map_err(Status::invalid_argument)?;
            let id = resolve_account_path_id(tx, relations, &path, currency).await?;
            lines.push((
                id,
                side,
                amount.abs(),
                format!(
                    "{}revaluation of {} at {}",
                    if reverse { "Reverse " } else { "Closing " },
                    valuation.rule.account,
                    date
                ),
            ));
        }
    }
    if lines.is_empty() {
        return Ok(None);
    }
    let journal_name = format!(
        "{}{}",
        if reverse { "R" } else { "V" },
        &Uuid::new_v4().simple().to_string()[..9]
    );
    let period_id =
        super::lifecycle::lookup_accounting_period(tx, relations.schema_id(), date).await?;
    let journal = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
        "INSERT INTO {} (schema_id, journal_name, currency, description, accounting_period_id) VALUES ({profile_id}, $1, $2, $3, $4) RETURNING id",
        relations.general_ledger_storage(),
        profile_id = relations.schema_id(),
    )))
    .bind(journal_name)
    .bind(currency)
    .bind(format!(
        "{}currency revaluation, run {run_id}",
        if reverse { "Reversal of " } else { "Closing " }
    ))
    .bind(period_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(db)?;
    let mut ids = Vec::new();
    for (index, (account, side, amount, description)) in lines.into_iter().enumerate() {
        let line_number = i32::try_from(index + 1)
            .map_err(|_| crate::i18n::status(tonic::Code::OutOfRange, "server-00ac059b461d"))?;
        let id = sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
            "INSERT INTO {} (schema_id, journal_entry_id, line_number, account_ref, side, amount, description) VALUES ({profile_id}, $1, $2, $3, $4, $5, $6) RETURNING id",
            relations.journal_lines_storage(),
            profile_id = relations.schema_id(),
        )))
        .bind(journal)
        .bind(line_number)
        .bind(account)
        .bind(side)
        .bind(*amount.amount())
        .bind(description)
        .fetch_one(&mut **tx)
        .await
        .map_err(db)?;
        ids.push(id);
    }
    crate::modules::accounting::posting::refresh_journal_totals(tx, relations, journal).await?;
    crate::modules::accounting::accounts::tracking::record_inserted_journal_lines(
        tx, relations, &ids,
    )
    .await?;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE {} SET closed_at = CURRENT_TIMESTAMP, closed_by = $2 WHERE schema_id = {profile_id} AND id = $1",
        relations.general_ledger_storage(),
        profile_id = relations.schema_id()
    )))
    .bind(journal)
    .bind(actor)
    .execute(&mut **tx)
    .await
    .map_err(db)?;
    crate::modules::accounting::accounts::tracking::record_journal_closed(tx, relations, journal)
        .await?;
    crate::search::enqueue_search_index_job(
        tx,
        relations.profile_name(),
        common::search::JOURNAL_TABLE_NAME,
        journal,
        crate::search::SearchIndexOperation::Upsert,
    )
    .await
    .map_err(|error| crate::error::internal(error.to_string()))?;
    Ok(Some(journal))
}

pub(crate) async fn ensure_not_generated(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    journal_id: i64,
) -> Result<(), Status> {
    let generated = sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS (SELECT 1 FROM accounting_revaluation_runs WHERE schema_id = $1 AND (journal_id = $2 OR reversal_journal_id = $2))",
    )
    .bind(schema_id)
    .bind(journal_id)
    .fetch_one(&mut **tx)
    .await
    .map_err(db)?;
    if generated {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-cb87708067ff",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn eur(amount: Decimal) -> IsoMoney {
        money_from_decimal(amount, "EUR").unwrap()
    }

    #[test]
    fn reopening_cancels_old_adjustment_before_late_payment_revaluation() {
        let initial = eur(dec!(204));
        let first = difference(eur(dec!(200)), initial).unwrap();
        assert_eq!(*first.amount(), dec!(-4));
        let reopened = initial.add(first).unwrap().add(-first).unwrap();
        assert_eq!(reopened, initial);
        let corrected = reopened.sub(eur(dec!(42))).unwrap();
        let second = difference(eur(dec!(160)), corrected).unwrap();
        assert_eq!(*second.amount(), dec!(-2));
        assert_eq!(*corrected.add(second).unwrap().amount(), dec!(160));
    }

    #[test]
    fn existing_adjustments_and_credit_balances_use_signed_book_values() {
        assert!(
            difference(
                eur(dec!(210)),
                eur(dec!(204)).add(eur(dec!(6))).unwrap()
            )
            .unwrap()
            .is_zero()
        );
        assert_eq!(
            *difference(eur(dec!(-210)), eur(dec!(-204)))
                .unwrap()
                .amount(),
            dec!(-6)
        );
        assert_eq!(
            *difference(eur(Decimal::ZERO), eur(dec!(2)))
                .unwrap()
                .amount(),
            dec!(-2)
        );
        assert!(difference(eur(dec!(1)), money_from_decimal(dec!(1), "CZK").unwrap()).is_err());
    }

    #[test]
    fn revaluation_decisions_are_explicit_and_exemptions_require_a_reason() {
        for mode in ["manual", "automatic"] {
            assert!(validate_mode(mode, "").is_ok());
        }
        for mode in ["", "disabled", "unconfigured"] {
            assert!(validate_mode(mode, "some reason").is_err());
        }
        assert!(validate_mode("not_applicable", "  ").is_err());
        assert!(validate_mode("not_applicable", "Accountant's documented classification").is_ok());
    }

    #[test]
    fn account_links_compare_both_api_integer_encodings() {
        assert_eq!(
            config_link(&Value {
                kind: Some(Kind::StringValue("123".into()))
            })
            .as_deref(),
            Some("123")
        );
        assert_eq!(
            config_link(&Value {
                kind: Some(Kind::NumberValue(123.0))
            })
            .as_deref(),
            Some("123")
        );
        assert_eq!(
            config_link(&Value {
                kind: Some(Kind::NullValue(0))
            })
            .as_deref(),
            Some("")
        );
        assert!(
            config_link(&Value {
                kind: Some(Kind::NumberValue(1.5))
            })
            .is_none()
        );
    }

    #[test]
    fn configuration_requires_foreign_currency_complete_mapping_and_policy() {
        let mut rule = Rule {
            account: "bank/czk".into(),
            currency: "CZK".into(),
            adjustment_account: "valuation".into(),
            gain_account: "gain".into(),
            loss_account: "loss".into(),
            policy: RevaluationPolicy::Official,
            rate_source: String::new(),
            period: RevaluationPeriod::Year,
        };
        assert!(validate_rule(&rule, "EUR").is_ok());
        assert_eq!(
            closing_conversion_purpose(&rule),
            ConversionPurpose::ClosingValuation {
                policy: ClosingRatePolicy::Published,
                source_id: None,
                reason: "Configured closing revaluation for bank/czk".into(),
            }
        );
        rule.policy = RevaluationPolicy::SavedCustom;
        rule.rate_source = "treasury".into();
        assert_eq!(
            closing_conversion_purpose(&rule),
            ConversionPurpose::ClosingValuation {
                policy: ClosingRatePolicy::Saved,
                source_id: Some("treasury".into()),
                reason: "Configured closing revaluation for bank/czk".into(),
            }
        );
        rule.currency = "EUR".into();
        assert!(validate_rule(&rule, "EUR").is_err());
        rule.currency = "CZK".into();
        rule.loss_account.clear();
        assert!(validate_rule(&rule, "EUR").is_err());
        rule.loss_account = "gain".into();
        assert!(validate_rule(&rule, "EUR").is_err());
        rule.loss_account = "loss".into();
        assert!(RevaluationPolicy::parse("guess").is_err());
    }
}
