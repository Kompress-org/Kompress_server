use common::field_type::{AccountingField, FieldType};
use rust_decimal::Decimal;
use sqlx::{Postgres, Row, Transaction};
use tonic::Status;

use super::{AccountSide, PostingLine, PostingPlan, ValidatedPosting};
use crate::capabilities::contracts::{RowContext, RowMutation, RowPhase};
use crate::catalog::shared::table_source::{load, quote};

pub(super) const ACCOUNTS: &str = "rounding_accounts";
pub(super) const RULES: &str = "rounding_rules";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum PaymentMethod {
    Cash,
    Card,
    BankTransfer,
    Other,
}

impl PaymentMethod {
    pub const VALUES: &'static [&'static str] = &["cash", "card", "bank_transfer", "other"];

    fn parse(value: &str) -> Result<Self, Status> {
        match value {
            "cash" => Ok(Self::Cash),
            "card" => Ok(Self::Card),
            "bank_transfer" => Ok(Self::BankTransfer),
            "other" => Ok(Self::Other),
            _ => Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-01d6548557d0",
            )),
        }
    }
}

#[derive(Clone, Copy)]
pub(super) enum SourceComponent {
    Primary,
    RoundingSettlement,
    RoundingResult,
}

impl SourceComponent {
    pub fn storage(self) -> &'static str {
        match self {
            Self::Primary => "primary",
            Self::RoundingSettlement => "rounding_settlement",
            Self::RoundingResult => "rounding_result",
        }
    }
}

struct Rule {
    table_id: i64,
    amount_due_column_id: i64,
    amount_due_link_column_id: Option<i64>,
    amount_paid_column_id: i64,
    payment_method_column_id: i64,
    increment: crate::column_types::stored_decimal::StoredDecimal,
    enabled: bool,
}

struct Column {
    table_definition_id: i64,
    physical_name: String,
    display_name: String,
    field_type: FieldType,
    currency: Option<String>,
    row_currency: common::row_currency::RowCurrency,
}

struct Binding {
    due: Column,
    paid: Column,
    method: Column,
    link: Option<Column>,
}

async fn column(
    tx: &mut Transaction<'_, Postgres>,
    schema: i64,
    id: i64,
) -> Result<Column, Status> {
    let row = sqlx::query!(
        "SELECT column_definition.table_definition_id, column_definition.physical_name,
                column_definition.display_name, column_definition.field_type, column_definition.currency,
                column_definition.currency_column, column_definition.currency_fill,
                column_definition.currency_source_link, column_definition.currency_source_column
         FROM table_definition_columns column_definition
         JOIN table_definitions definition ON definition.id = column_definition.table_definition_id
         WHERE column_definition.id = $1 AND definition.schema_id = $2 AND definition.deleted = FALSE",
        id,
        schema,
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(crate::error::internal)?
    .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-b836d8201475"))?;
    Ok(Column {
        table_definition_id: row.table_definition_id,
        physical_name: row.physical_name,
        display_name: row.display_name,
        field_type: crate::table_definition::models::decode_field_type(&row.field_type, "field_type")
            .map_err(crate::error::internal)?,
        currency: row.currency,
        row_currency: crate::column_types::row_currency::decode(
            row.currency_column,
            row.currency_fill,
            row.currency_source_link,
            row.currency_source_column,
        )
        .map_err(crate::error::internal)?,
    })
}

fn validate_increment(increment: Decimal) -> Result<(), Status> {
    let money = crate::column_types::money::money_from_decimal(increment, "EUR")
        .map_err(Status::invalid_argument)?;
    let rounded = money.round(money.currency().exponent, rusty_money::Round::HalfUp);
    if !money.is_positive()
        || money
            .gt(&crate::column_types::money::IsoMoney::from_decimal(
                Decimal::ONE,
                money.currency(),
            ))
            .map_err(crate::error::money)?
        || !money.eq(&rounded).map_err(crate::error::money)?
    {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-0bfe97ab966d",
        ));
    }
    Ok(())
}

async fn bind(
    tx: &mut Transaction<'_, Postgres>,
    schema: i64,
    rule: &Rule,
) -> Result<Binding, Status> {
    validate_increment(rule.increment.0)?;
    let valid: bool = sqlx::query_scalar!(
        r#"SELECT EXISTS (SELECT 1 FROM table_accounting_definitions accounting
         JOIN table_definitions definition ON definition.id = accounting.table_definition_id
         JOIN schemas profile ON profile.id = definition.schema_id
         JOIN table_definition_columns debit ON debit.table_definition_id = definition.id
             AND debit.physical_name = accounting.debit_physical_column
         WHERE definition.id = $1 AND definition.schema_id = $2 AND definition.deleted = FALSE
             AND profile.accounting_currency = 'EUR') AS "exists!""#,
        rule.table_id,
        schema,
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    if !valid {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-be98fbfe653d",
        ));
    }
    let due = column(tx, schema, rule.amount_due_column_id).await?;
    let paid = column(tx, schema, rule.amount_paid_column_id).await?;
    let method = column(tx, schema, rule.payment_method_column_id).await?;
    let link = match rule.amount_due_link_column_id {
        Some(id) => {
            let link = column(tx, schema, id).await?;
            let valid: bool = sqlx::query_scalar!(
                r#"SELECT EXISTS (SELECT 1 FROM table_definition_links WHERE source_table_id = $1 AND column_id = $2 AND linked_table_id = $3) AS "exists!""#,
                rule.table_id, id, due.table_definition_id,
            )
                .fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
            if !valid || link.table_definition_id != rule.table_id {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-efcbae39c8f5",
                ));
            }
            crate::table_definition::operations::link_column_projection::require_copied_input(
                &mut **tx, id, true, &link.display_name,
            ).await?;
            Some(link)
        }
        None => {
            if due.table_definition_id != rule.table_id {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-efa7e3aa632f",
                ));
            }
            None
        }
    };
    let mut inputs = vec![(rule.amount_paid_column_id, &paid), (rule.payment_method_column_id, &method)];
    if link.is_none() {
        inputs.push((rule.amount_due_column_id, &due));
    }
    for (id, column) in inputs {
        crate::table_definition::operations::link_column_projection::require_copied_input(
            &mut **tx, id, false, &column.display_name,
        ).await?;
        // A currency locked to its source is final once a row uses it, so it
        // is stable whatever mode its link has.
        let currency_inputs = sqlx::query!(
            r#"SELECT currency.id AS "id!", FALSE AS "follow_link!" FROM table_definition_columns amount
             JOIN table_definition_columns currency ON currency.table_definition_id = amount.table_definition_id
               AND currency.physical_name = amount.currency_column
             WHERE amount.id = $1
             UNION
             SELECT link.id, TRUE FROM table_definition_columns amount
             JOIN table_definition_columns currency ON currency.table_definition_id = amount.table_definition_id
               AND (currency.id = amount.id OR currency.physical_name = amount.currency_column)
             JOIN table_definition_columns link ON link.table_definition_id = currency.table_definition_id
               AND link.physical_name = currency.currency_source_link
             WHERE amount.id = $1 AND currency.currency_fill IS DISTINCT FROM 'locked_to_source'"#,
            id,
        ).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
        for input in currency_inputs {
            crate::table_definition::operations::link_column_projection::require_copied_input(
                &mut **tx, input.id, input.follow_link, &column.display_name,
            ).await?;
        }
    }
    if paid.table_definition_id != rule.table_id || method.table_definition_id != rule.table_id {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-72958d55bc92",
        ));
    }
    for money in [&due, &paid] {
        if !money.field_type.is_money()
            || (money.currency.as_deref() != Some("EUR") && !money.row_currency.is_row_money())
        {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-7d1d3039d00e",
            ));
        }
    }
    if method.field_type != FieldType::Accounting(AccountingField::PaymentMethod)
    {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-07ac6255bab8",
        ));
    }
    if rule.amount_due_column_id == rule.amount_paid_column_id {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-b1b222cc8e2e",
        ));
    }
    Ok(Binding {
        due,
        paid,
        method,
        link,
    })
}

async fn rule(
    tx: &mut Transaction<'_, Postgres>,
    schema: i64,
    table: i64,
) -> Result<Option<Rule>, Status> {
    sqlx::query_as!(
        Rule,
        r#"SELECT table_id, amount_due_column_id, amount_due_link_column_id, amount_paid_column_id,
                payment_method_column_id, increment AS "increment: crate::column_types::stored_decimal::StoredDecimal", enabled
         FROM rounding_rules WHERE schema_id = $1 AND table_id = $2 AND NOT deleted"#,
        schema,
        table,
    ).fetch_optional(&mut **tx).await.map_err(crate::error::internal)
}

async fn accounts(tx: &mut Transaction<'_, Postgres>, schema: i64) -> Result<(i64, i64), Status> {
    let accounts = sqlx::query!(
        "SELECT gain_account, loss_account FROM rounding_accounts WHERE schema_id = $1 AND NOT deleted",
        schema,
    ).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?
        .ok_or_else(|| crate::i18n::status(tonic::Code::FailedPrecondition, "server-a732dd6399dd"))?;
    let (gain, loss) = (accounts.gain_account, accounts.loss_account);
    if gain == loss {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-281e04839a85",
        ));
    }
    for id in [gain, loss] {
        super::inventory::validate_account(tx, schema, id, "EUR").await?;
    }
    Ok((gain, loss))
}

pub(super) async fn row<O>(
    tx: &mut Transaction<'_, Postgres>,
    phase: RowPhase,
    context: &RowContext<'_, O>,
) -> Result<(), Status> {
    let schema = context.table.schema_id;
    if phase == RowPhase::BeforeWrite {
        if context.table.table_name == RULES {
            let role: Option<String> = sqlx::query_scalar!("SELECT role FROM users WHERE id = $1", context.actor_id)
                .fetch_optional(&mut **tx)
                .await
                .map_err(crate::error::internal)?;
            require_superadmin(role.as_deref())?;
        }
        super::periods::lifecycle::lock_schema_periods_exclusive(tx, schema).await?;
        super::periods::lifecycle::ensure_profile_unapproved(tx, schema, "reconfigured").await?;
        return Ok(());
    }
    if context.mutation == RowMutation::Delete {
        if context.table.table_name == ACCOUNTS {
            let enabled: bool = sqlx::query_scalar!(r#"SELECT EXISTS (SELECT 1 FROM rounding_rules WHERE schema_id = $1 AND enabled AND NOT deleted) AS "exists!""#, schema)
                .fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
            if enabled {
                return Err(crate::i18n::status(
                    tonic::Code::FailedPrecondition,
                    "server-4e266f5c6050",
                ));
            }
        }
        return Ok(());
    }
    if context.table.table_name == ACCOUNTS {
        accounts(tx, schema).await?;
    } else {
        let table: i64 = sqlx::query_scalar!(
            "SELECT table_id FROM rounding_rules WHERE id = $1 AND schema_id = $2",
            context.record_id,
            schema,
        )
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        let rule = rule(tx, schema, table)
            .await?
            .ok_or_else(|| crate::error::internal("Cash rounding rule disappeared"))?;
        bind(tx, schema, &rule).await?;
        if rule.enabled {
            accounts(tx, schema).await?;
        }
    }
    Ok(())
}

fn require_superadmin(role: Option<&str>) -> Result<(), Status> {
    if role != Some(crate::auth::rbac::SUPERADMIN) {
        return Err(crate::i18n::status(
            tonic::Code::PermissionDenied,
            "server-6cee2dbe3d4c",
        ));
    }
    Ok(())
}

fn difference(
    due: crate::column_types::money::IsoMoney,
    paid: Option<crate::column_types::money::IsoMoney>,
    method: PaymentMethod,
    increment: Decimal,
) -> Result<Option<crate::column_types::money::IsoMoney>, Status> {
    validate_increment(increment)?;
    if method != PaymentMethod::Cash {
        return Ok(None);
    }
    let Some(paid) = paid else {
        return Ok(None);
    };
    if !due
        .eq(&due.round(2, rusty_money::Round::HalfUp))
        .map_err(crate::error::money)?
        || !paid
            .eq(&paid.round(2, rusty_money::Round::HalfUp))
            .map_err(crate::error::money)?
    {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-d9ae9fa65da3",
        ));
    }
    let rounded = due
        .div(increment)
        .map_err(crate::error::money)?
        .round(0, rusty_money::Round::HalfUp)
        .mul(increment)
        .map_err(crate::error::money)?;
    let adjustment = rounded.sub(due).map_err(crate::error::money)?;
    if !paid.eq(&rounded).map_err(crate::error::money)? || adjustment.is_zero() {
        return Ok(None);
    }
    Ok(Some(adjustment))
}

fn adjustment_sides(
    side: AccountSide,
    difference: crate::column_types::money::IsoMoney,
) -> (AccountSide, AccountSide) {
    let settlement = match (side, difference.is_negative()) {
        (AccountSide::Debit, false) | (AccountSide::Credit, true) => AccountSide::Debit,
        _ => AccountSide::Credit,
    };
    let result = match settlement {
        AccountSide::Debit => AccountSide::Credit,
        AccountSide::Credit => AccountSide::Debit,
    };
    (settlement, result)
}

pub(super) struct Adjustment {
    pub settlement: ValidatedPosting,
    pub result: ValidatedPosting,
    pub result_account: i64,
}

pub(super) async fn prepare(
    tx: &mut Transaction<'_, Postgres>,
    schema: i64,
    table: i64,
    record: i64,
    account: i64,
    posting: &ValidatedPosting,
) -> Result<Option<Adjustment>, Status> {
    super::periods::lifecycle::lock_schema_periods_shared(tx, schema).await?;
    // Cash rounding is a rule of EUR cash; a row on an account in another
    // currency has nothing to round.
    if posting.currency() != "EUR" {
        return Ok(None);
    }
    let Some(rule) = rule(tx, schema, table).await?.filter(|rule| rule.enabled) else {
        return Ok(None);
    };
    let binding = bind(tx, schema, &rule).await?;
    let paid_row_money = binding.paid.row_currency.is_row_money();
    let due_row_money = binding.due.row_currency.is_row_money();
    let same_table = binding.due.table_definition_id == table;
    let source = if paid_row_money || (same_table && due_row_money) {
        load(&mut **tx, table).await?
    } else {
        let mut needed = vec![
            binding.paid.physical_name.as_str(),
            binding.method.physical_name.as_str(),
        ];
        if let Some(link) = &binding.link {
            needed.push(link.physical_name.as_str());
        } else {
            needed.push(binding.due.physical_name.as_str());
        }
        crate::catalog::shared::link_paths::load_columns(&mut **tx, table, &needed).await?
    };
    let due_source = if same_table {
        source.clone()
    } else if due_row_money {
        load(&mut **tx, binding.due.table_definition_id).await?
    } else {
        crate::catalog::shared::link_paths::load_columns(
            &mut **tx,
            binding.due.table_definition_id,
            &[binding.due.physical_name.as_str()],
        )
        .await?
    };
    let sources = if paid_row_money || (same_table && due_row_money) {
        let columns = crate::catalog::shared::column_mapping::load_table_column_mappings(
            &mut **tx, table, &[],
        ).await.map_err(crate::error::internal)?;
        crate::column_types::row_currency::CurrencySources::load(
            &mut **tx, table, &columns,
        ).await?
    } else {
        crate::column_types::row_currency::CurrencySources::default()
    };
    let due_sources = if same_table {
        sources.clone()
    } else if due_row_money {
        let columns = crate::catalog::shared::column_mapping::load_table_column_mappings(
            &mut **tx, binding.due.table_definition_id, &[],
        ).await.map_err(crate::error::internal)?;
        crate::column_types::row_currency::CurrencySources::load(
            &mut **tx, binding.due.table_definition_id, &columns,
        ).await?
    } else {
        crate::column_types::row_currency::CurrencySources::default()
    };
    let currency_expression = |table: &str, column: &Column, sources: &crate::column_types::row_currency::CurrencySources| {
        crate::column_types::row_currency::currency_sql(&column.row_currency, &format!("{table}."), sources)
            .map(|currency| currency.unwrap_or_else(|| "'EUR'::TEXT".to_string()))
    };
    let paid_currency = currency_expression("source", &binding.paid, &sources)?;
    let (due_expression, due_currency, join) = match &binding.link {
        Some(link) => (
            format!("invoice.{}", quote(&binding.due.physical_name)),
            currency_expression("invoice", &binding.due, &due_sources)?,
            format!(
                "LEFT JOIN {} invoice ON invoice.id = source.{} AND NOT invoice.deleted",
                due_source.read_sql(),
                quote(&link.physical_name),
            ),
        ),
        None => (
            format!("source.{}", quote(&binding.due.physical_name)),
            currency_expression("source", &binding.due, &due_sources)?,
            String::new(),
        ),
    };
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT {due_expression} AS due, {due_currency} AS due_currency,
                source.{paid} AS paid, {paid_currency} AS paid_currency, source.{method} AS method
         FROM {source} source {join} WHERE source.id = $1 AND NOT source.deleted",
        paid = quote(&binding.paid.physical_name),
        method = quote(&binding.method.physical_name),
        source = source.read_sql(),
    )))
    .bind(record)
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    // Only amounts both in EUR are rounded. An amount without a currency is
    // empty, which the reads below deal with.
    for currency in ["due_currency", "paid_currency"] {
        let currency: Option<String> = row.try_get(currency).map_err(crate::error::internal)?;
        let Some(currency) = currency.filter(|currency| !currency.is_empty()) else {
            continue;
        };
        let currency = crate::column_types::money::require_iso_currency_code(&currency)
            .map_err(crate::error::internal)?;
        if currency != rusty_money::iso::EUR {
            return Ok(None);
        }
    }
    let paid = crate::column_types::stored_money::read_optional_money(&row, "paid", "EUR")?;
    if paid.is_none() {
        return Ok(None);
    }
    let method: Option<String> = row.try_get("method").map_err(crate::error::internal)?;
    let method = PaymentMethod::parse(
        method
            .as_deref()
            .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-7aea5f587da0"))?,
    )?;
    if method != PaymentMethod::Cash {
        return Ok(None);
    }
    let due = crate::column_types::stored_money::read_optional_money(&row, "due", "EUR")?
        .ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-715dba4c6c96")
        })?;
    let Some(delta) = difference(
        due,
        paid,
        method,
        rule.increment.0,
    )?
    else {
        return Ok(None);
    };
    let line = posting
        .lines()
        .first()
        .ok_or_else(|| crate::error::internal("Missing invoice posting"))?;
    if line.money() != due {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-dc9eac0dd590",
        ));
    }
    let (gain, loss) = accounts(tx, schema).await?;
    if account == gain || account == loss {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-6ac3762da92c",
        ));
    }
    let (settlement_side, result_side) = adjustment_sides(line.side(), delta);
    let result_account = match result_side {
        AccountSide::Credit => gain,
        AccountSide::Debit => loss,
    };
    let tracking =
        super::accounts::tracking::resolve_account_tracking_relation(&mut **tx, &source.schema)
            .await?;
    let path: String = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT number FROM {} WHERE id = $1 AND NOT deleted",
        tracking.table()
    )))
    .bind(result_account)
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    let result_path = super::AccountNumber::parse(&path).map_err(Status::invalid_argument)?;
    let amount = delta.abs();
    let make = |path, side| -> Result<ValidatedPosting, Status> {
        let line = match side {
            AccountSide::Debit => PostingLine::debit(path, amount, "Cash rounding".into()),
            AccountSide::Credit => PostingLine::credit(path, amount, "Cash rounding".into()),
        }
        .map_err(Status::invalid_argument)?;
        PostingPlan::new(vec![line])
            .validate()
    };
    Ok(Some(Adjustment {
        settlement: make(line.account().clone(), settlement_side)?,
        result: make(result_path, result_side)?,
        result_account,
    }))
}

pub(super) async fn guard_account_removal(
    tx: &mut Transaction<'_, Postgres>,
    profile: &str,
    account: i64,
) -> Result<(), Status> {
    let used: bool = sqlx::query_scalar!(
        r#"SELECT EXISTS (SELECT 1 FROM rounding_accounts settings JOIN schemas profile ON profile.id = settings.schema_id
         WHERE profile.name = $1 AND NOT settings.deleted AND $2 IN (gain_account, loss_account)) AS "exists!""#,
        profile,
        account,
    ).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    if used {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-8ce4d190492f",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    fn d(value: &str) -> Decimal {
        value.parse().unwrap()
    }

    fn m(value: &str) -> crate::column_types::money::IsoMoney {
        crate::column_types::money::money_from_decimal(d(value), "EUR").unwrap()
    }

    #[test]
    fn only_exact_cash_settlements_are_rounded() {
        for (due, paid, expected) in [
            ("130.23", "130.25", Some("0.02")),
            ("130.22", "130.20", Some("-0.02")),
            ("130.25", "130.25", None),
            ("130.23", "130.24", None),
            ("130.23", "140.00", None),
            ("130.23", "100.00", None),
            ("-130.23", "-130.25", Some("-0.02")),
            ("0.02", "0.00", Some("-0.02")),
        ] {
            assert_eq!(
                difference(m(due), Some(m(paid)), PaymentMethod::Cash, d("0.05")).unwrap(),
                expected.map(m)
            );
        }
        for method in [
            PaymentMethod::Card,
            PaymentMethod::BankTransfer,
            PaymentMethod::Other,
        ] {
            assert_eq!(
                difference(m("130.23"), Some(m("130.25")), method, d("0.05")).unwrap(),
                None
            );
        }
        assert_eq!(
            difference(m("130.23"), None, PaymentMethod::Cash, d("0.05")).unwrap(),
            None
        );
    }

    #[test]
    fn increments_ties_and_invalid_amounts() {
        for increment in ["0", "-0.05", "0.005", "2"] {
            assert!(validate_increment(d(increment)).is_err());
        }
        assert_eq!(
            difference(m("1.25"), Some(m("1.30")), PaymentMethod::Cash, d("0.10")).unwrap(),
            Some(m("0.05"))
        );
        assert_eq!(
            difference(m("-1.25"), Some(m("-1.30")), PaymentMethod::Cash, d("0.10")).unwrap(),
            Some(m("-0.05"))
        );
        assert!(difference(m("1.231"), Some(m("1.25")), PaymentMethod::Cash, d("0.05")).is_err());
        assert!(PaymentMethod::parse("Cash").is_err());
    }

    #[test]
    fn receivables_payables_and_refunds_choose_opposite_balanced_sides() {
        assert_eq!(
            adjustment_sides(AccountSide::Debit, m("0.02")),
            (AccountSide::Debit, AccountSide::Credit)
        );
        assert_eq!(
            adjustment_sides(AccountSide::Debit, m("-0.02")),
            (AccountSide::Credit, AccountSide::Debit)
        );
        assert_eq!(
            adjustment_sides(AccountSide::Credit, m("0.02")),
            (AccountSide::Credit, AccountSide::Debit)
        );
        assert_eq!(
            adjustment_sides(AccountSide::Credit, m("-0.02")),
            (AccountSide::Debit, AccountSide::Credit)
        );
    }

    #[test]
    fn bindings_require_superadmin() {
        assert!(require_superadmin(Some(crate::auth::rbac::SUPERADMIN)).is_ok());
        for role in [None, Some("accountant"), Some("admin")] {
            assert!(require_superadmin(role).is_err());
        }
    }
}
