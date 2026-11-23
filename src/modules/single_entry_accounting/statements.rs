use crate::column_types::money as amounts;
use std::collections::BTreeMap;

use common::proto::komp_ac::single_entry_accounting as api;
use sqlx::PgConnection;
use tonic::Status;

use super::form::{self, collect};
use super::{books, model, storage};
use crate::column_types::money::{IsoMoney, money_to_proto};

type Details = BTreeMap<String, IsoMoney>;

fn income(
    workspace: &api::Workspace,
) -> Result<(Vec<api::StatementLine>, Vec<api::CategoryTotal>), Status> {
    let accounting = workspace.accounting_currency.as_str();
    let mut amounts: Details = BTreeMap::new();
    for posting in &workspace.postings {
        for line in &posting.lines {
            if line.target != api::LineTarget::Category as i32 {
                continue;
            }
            form::collect(
                &mut amounts,
                &line.category_id,
                amounts::read_money_proto_in(line.amount_accounting.as_ref(), accounting)?,
            )?;
        }
    }
    let mut details = Details::new();
    let mut categories = Vec::new();
    for category in &workspace.categories {
        let Some(amount) = amounts.remove(&category.id) else {
            continue;
        };
        // A category without a line stays outside the tax base.
        if !category.line_id.is_empty() {
            collect(&mut details, &category.line_id, amount)?;
        }
        categories.push(api::CategoryTotal {
            category_id: category.id.clone(),
            name: category.name.clone(),
            kind: category.kind,
            line_id: category.line_id.clone(),
            amount_accounting: Some(money_to_proto(&amount)),
        });
    }
    if !amounts.is_empty() {
        return Err(Status::data_loss(
            "A posting line refers to an unknown category",
        ));
    }
    Ok((
        form::evaluate(
            &workspace.form_lines,
            api::Statement::IncomeAndExpenses,
            &details,
            None,
            accounting,
        )?,
        categories,
    ))
}

/// The profile class an item names.
pub(super) fn item_class<'a>(
    classes: &'a [api::BookClass],
    id: &str,
) -> Result<&'a api::BookClass, Status> {
    classes
        .iter()
        .find(|class| class.id == id)
        .ok_or_else(|| Status::data_loss("A book item names a missing class"))
}

/// The line of money in transit, required once money is in transit.
fn transit_line(workspace: &api::Workspace, transit: IsoMoney) -> Result<Option<&str>, Status> {
    let line = workspace
        .settings
        .as_ref()
        .map(|settings| settings.transit_line_id.as_str())
        .unwrap_or_default();
    if line.is_empty() && !transit.is_zero() {
        return Err(Status::failed_precondition(
            "Select the statement line of money in transit in the accounting settings",
        ));
    }
    Ok((!line.is_empty()).then_some(line))
}

fn assets(
    workspace: &api::Workspace,
    transit: IsoMoney,
    previous: Option<&api::Statements>,
) -> Result<Vec<api::StatementLine>, Status> {
    let accounting = workspace.accounting_currency.as_str();
    let mut details = Details::new();
    for account in &workspace.cash_accounts {
        let amount = amounts::read_money_proto_in(account.balance_accounting.as_ref(), accounting)?;
        let bank = model::choice::<api::CashAccountKind>(account.kind, "cash account kind")?
            == api::CashAccountKind::Bank;
        if bank && amount.is_negative() {
            // An overdrawn bank account is a liability, not a negative asset.
            if account.overdraft_line_id.is_empty() {
                return Err(Status::failed_precondition(format!(
                    "Select the overdraft line of the overdrawn account {}",
                    account.name
                )));
            }
            collect(&mut details, &account.overdraft_line_id, -amount)?;
        } else {
            collect(&mut details, &account.line_id, amount)?;
        }
    }
    for obligation in &workspace.obligations {
        let class = item_class(&workspace.classes, &obligation.class_id)?;
        let amount = amounts::read_money_proto_in(obligation.outstanding_accounting.as_ref(), accounting)?;
        collect(
            &mut details,
            super::obligations::line_id(obligation, class),
            amount,
        )?;
    }
    for register in &workspace.register_items {
        let class = item_class(&workspace.classes, &register.class_id)?;
        collect(
            &mut details,
            &class.line_id,
            amounts::read_money_proto_in(register.value_accounting.as_ref(), accounting)?,
        )?;
    }
    if let Some(line) = transit_line(workspace, transit)? {
        collect(&mut details, line, transit)?;
    }
    form::evaluate(
        &workspace.form_lines,
        api::Statement::AssetsAndLiabilities,
        &details,
        previous.map(|value| value.assets_and_liabilities.as_slice()),
        accounting,
    )
}

pub(super) async fn comparatives(
    connection: &mut PgConnection,
    schema: i64,
    period: i64,
) -> Result<Option<api::Comparatives>, Status> {
    let value: Option<serde_json::Value> = sqlx::query_scalar!("SELECT balances FROM single_entry_comparatives_history WHERE schema_id = $1 AND period_id = $2 ORDER BY revision DESC LIMIT 1", schema, period).fetch_optional(connection).await.map_err(crate::error::internal)?;
    value
        .map(serde_json::from_value)
        .transpose()
        .map_err(crate::error::internal)
}

/// Comparative balances on the current form: detail asset and liability lines
/// are entered, totals are calculated and checked when supplied. Only money in
/// transit may be negative.
fn normalize_comparatives(
    lines: &[api::FormLine],
    transit_line: &str,
    values: &[api::StatementLine],
    accounting: &str,
) -> Result<Vec<api::StatementLine>, Status> {
    let mut supplied = Details::new();
    let mut details = Details::new();
    for value in values {
        let amount = amounts::read_money_proto_in(value.amount_accounting.as_ref(), accounting)?;
        if supplied.insert(value.line_id.clone(), amount).is_some() {
            return Err(Status::invalid_argument(
                "A comparative statement line is repeated",
            ));
        }
        let line = lines
            .iter()
            .find(|line| line.id == value.line_id && !line.archived && line.statement == api::Statement::AssetsAndLiabilities as i32)
            .ok_or_else(|| Status::invalid_argument("Use a current asset or liability line of the statement form for comparative balances"))?;
        if line.section == 0 {
            continue;
        }
        if amount.is_negative() && line.id != transit_line {
            return Err(Status::invalid_argument(
                "Comparative assets and liabilities must be nonnegative; use the appropriate liability line for an overdraft",
            ));
        }
        details.insert(line.id.clone(), amount);
    }
    let result = form::evaluate(
        lines,
        api::Statement::AssetsAndLiabilities,
        &details,
        None,
        accounting,
    )?;
    for line in &result {
        if let Some(amount) = supplied.get(&line.line_id) {
            if !amounts::same(amount, &amounts::read_money_proto_in(line.amount_accounting.as_ref(), accounting)?)? {
                return Err(Status::invalid_argument(
                    "Comparative totals do not match the individual balances",
                ));
            }
        }
    }
    Ok(result)
}

fn normalize_comparative_input(
    input: &mut api::Comparatives,
    starts_on: jiff::civil::Date,
    lines: &[api::FormLine],
    transit_line: &str,
    accounting: &str,
) -> Result<(), Status> {
    input.source_reference = model::text(
        &input.source_reference,
        "previous statement reference or reason for omission",
        !input.omitted,
        4096,
    )?;
    if input.omitted {
        if !input.previous_starts_on.is_empty()
            || !input.previous_ends_on.is_empty()
            || !input.balances.is_empty()
        {
            return Err(Status::invalid_argument(
                "Omitted comparatives cannot contain a previous period or balances",
            ));
        }
        return Ok(());
    }
    let starts = model::date(&input.previous_starts_on, "previous period start")?;
    let ends = model::date(&input.previous_ends_on, "previous period end")?;
    if starts > ends
        || ends
            .tomorrow()
            .map_err(|_| Status::out_of_range("Previous period end is out of range"))?
            != starts_on
    {
        return Err(Status::invalid_argument(
            "The comparative period must immediately precede the initial period",
        ));
    }
    input.balances = normalize_comparatives(lines, transit_line, &input.balances, accounting)?;
    Ok(())
}

pub(super) async fn save_comparatives(
    connection: &mut PgConnection,
    schema: i64,
    actor: uuid::Uuid,
    mut input: api::Comparatives,
) -> Result<api::Comparatives, Status> {
    use jiff_sqlx::ToSqlx;
    let period =
        storage::open_period(connection, schema, model::id(&input.period_id, "period")?).await?;
    let earlier: bool = sqlx::query_scalar!(r#"SELECT EXISTS (SELECT 1 FROM se_periods WHERE schema_id = $1 AND starts_on < $2) AS "exists!""#, schema, period.starts_on.to_sqlx() as _).fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
    if earlier {
        return Err(Status::failed_precondition(
            "Later periods use this profile's closed statements as comparative figures",
        ));
    }
    let current = comparatives(connection, schema, period.id).await?;
    let revision = current
        .as_ref()
        .map(|value| value.revision.as_str())
        .unwrap_or("");
    if input.revision != revision {
        return Err(Status::aborted(
            "Comparative balances changed; reload them before saving",
        ));
    }
    let lines = storage::form_lines(connection, schema).await?;
    let settings = books::settings(connection, schema).await?;
    let accounting = storage::accounting_currency(connection, schema).await?;
    normalize_comparative_input(
        &mut input,
        period.starts_on,
        &lines,
        &settings.transit_line_id,
        &accounting,
    )?;
    let revision = model::optional_id(revision, "comparatives revision")?
        .unwrap_or(0)
        .checked_add(1)
        .ok_or_else(|| Status::out_of_range("Comparatives revision exhausted"))?;
    input.revision = revision.to_string();
    sqlx::query!(
        "INSERT INTO single_entry_comparatives_history (schema_id, period_id, revision, balances, changed_by) VALUES ($1, $2, $3, $4, $5)",
        schema, period.id, revision, serde_json::to_value(&input).map_err(crate::error::internal)?, actor,
    )
        .execute(connection).await.map_err(crate::error::internal)?;
    Ok(input)
}

pub(super) async fn preview(
    connection: &mut PgConnection,
    schema: i64,
    period_id: i64,
) -> Result<api::Statements, Status> {
    use jiff_sqlx::ToSqlx;
    let period = storage::period(connection, schema, period_id).await?;
    if period.state == api::PeriodState::Closed {
        let snapshot: Option<serde_json::Value> = sqlx::query_scalar!(
            "SELECT statements FROM se_periods WHERE schema_id = $1 AND id = $2",
            schema,
            period_id,
        )
        .fetch_one(connection)
        .await
        .map_err(crate::error::internal)?;
        return serde_json::from_value(
            snapshot
                .ok_or_else(|| Status::data_loss("The closed period has no statement snapshot"))?,
        )
        .map_err(crate::error::internal);
    }
    let workspace = books::workspace(connection, schema, &period_id.to_string()).await?;
    let transit = sqlx::query_scalar!(
        r#"SELECT COALESCE(SUM(line.amount_accounting), 0) AS "transit!: crate::column_types::stored_decimal::StoredDecimal" FROM se_posting_lines line
         JOIN se_postings posting ON posting.schema_id = line.schema_id AND posting.id = line.posting_id
         WHERE line.schema_id = $1 AND line.transfer_reference IS NOT NULL AND posting.booked_on <= $2"#,
        schema, period.ends_on.to_sqlx() as _,
    ).fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
    let accounting = workspace.accounting_currency.as_str();
    let transit = crate::column_types::money::money_from_decimal(transit.0, accounting)
        .map_err(crate::error::internal)?;
    let previous: Option<serde_json::Value> = sqlx::query_scalar!("SELECT statements FROM se_periods WHERE schema_id = $1 AND ends_on < $2 ORDER BY ends_on DESC LIMIT 1", schema, period.starts_on.to_sqlx() as _).fetch_optional(&mut *connection).await.map_err(crate::error::internal)?.flatten();
    let mut previous: Option<api::Statements> = previous
        .map(serde_json::from_value)
        .transpose()
        .map_err(crate::error::internal)?;
    if previous.is_none() {
        if let Some(imported) = workspace
            .comparatives
            .as_ref()
            .filter(|value| !value.omitted)
        {
            previous = Some(api::Statements {
                period: Some(api::Period {
                    starts_on: imported.previous_starts_on.clone(),
                    ends_on: imported.previous_ends_on.clone(),
                    ..Default::default()
                }),
                assets_and_liabilities: imported.balances.clone(),
                ..Default::default()
            });
        }
    }
    let (income_and_expenses, categories) = income(&workspace)?;
    let assets_and_liabilities = assets(&workspace, transit, previous.as_ref())?;
    let mut cash = amounts::zero(accounting)?;
    let mut bank = cash;
    for account in &workspace.cash_accounts {
        let amount = amounts::read_money_proto_in(account.balance_accounting.as_ref(), accounting)?;
        if model::choice::<api::CashAccountKind>(account.kind, "cash account kind")?
            == api::CashAccountKind::Cash
        {
            cash = amounts::add(cash, amount)?;
        } else {
            bank = amounts::add(bank, amount)?;
        }
    }
    let mut result = api::Statements {
        period: workspace
            .periods
            .iter()
            .find(|value| value.id == period_id.to_string())
            .cloned(),
        income_and_expenses,
        assets_and_liabilities,
        categories,
        cash_balance_accounting: Some(money_to_proto(&cash)),
        bank_balance_accounting: Some(money_to_proto(&bank)),
        transfers_in_transit_accounting: Some(money_to_proto(&transit)),
        generated_at: String::new(),
        r#final: false,
        fingerprint: String::new(),
        accounting_currency: workspace.accounting_currency.clone(),
    };
    // Include immutable evidence and obligation revisions so zero-net corrections also invalidate a preview.
    result.fingerprint = storage::fingerprint(&(&result, &workspace))?;
    result.generated_at = jiff::Timestamp::now().to_string();
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal::Decimal;
    use rust_decimal_macros::dec;

    use super::form::standard_form;

    fn amount(lines: &[api::StatementLine], line: u32) -> Decimal {
        *amounts::read_money_proto_in(
            lines
                .iter()
                .find(|value| value.line_id == line.to_string())
                .unwrap()
                .amount_accounting
                .as_ref(),
            "EUR",
        )
        .unwrap()
        .amount()
    }

    fn eur(value: &str) -> Option<common::proto::komp_ac::common::Money> {
        Some(money_to_proto(&amounts::money(value, "EUR").unwrap()))
    }

    fn text(value: &Option<common::proto::komp_ac::common::Money>) -> &str {
        &value.as_ref().unwrap().amount
    }

    fn balance(line: u32, value: &str) -> api::StatementLine {
        api::StatementLine {
            line_id: line.to_string(),
            amount_accounting: eur(value),
            ..Default::default()
        }
    }

    #[test]
    fn comparative_omission_is_explicit_and_does_not_mean_zero_balances() {
        let lines = standard_form();
        let starts = "2026-01-01".parse().unwrap();
        let mut input = api::Comparatives {
            period_id: "1".into(),
            revision: "3".into(),
            omitted: true,
            source_reference: "New business".into(),
            ..Default::default()
        };
        normalize_comparative_input(&mut input, starts, &lines, "21", "EUR").unwrap();
        assert!(input.balances.is_empty());
        assert!(input.previous_starts_on.is_empty());
        assert!(input.previous_ends_on.is_empty());
        assert_eq!(input.revision, "3");
        input.balances.push(balance(18, "0"));
        assert!(normalize_comparative_input(&mut input, starts, &lines, "21", "EUR").is_err());
        input.balances.clear();
        input.previous_starts_on = "2025-01-01".into();
        input.previous_ends_on = "2025-12-31".into();
        assert!(normalize_comparative_input(&mut input, starts, &lines, "21", "EUR").is_err());
        input.omitted = false;
        normalize_comparative_input(&mut input, starts, &lines, "21", "EUR").unwrap();
        assert_eq!(input.balances.len(), 21);
        assert!(
            input
                .balances
                .iter()
                .all(|line| text(&line.amount_accounting) == "0.00")
        );
    }

    #[test]
    fn comparative_totals_are_calculated_without_double_counting_and_checked_when_supplied() {
        let lines = standard_form();
        let mut supplied = vec![
            balance(18, "100"),
            balance(28, "300"),
            balance(21, "-10"),
            balance(35, "500"),
        ];
        let result = normalize_comparatives(&lines, "21", &supplied, "EUR").unwrap();
        assert_eq!(amount(&result, 22), dec!(390));
        assert_eq!(amount(&result, 25), dec!(500));
        assert_eq!(amount(&result, 26), dec!(-110));
        assert_eq!(
            normalize_comparatives(&lines, "21", &result, "EUR").unwrap(),
            result
        );
        supplied.push(balance(22, "400"));
        assert!(normalize_comparatives(&lines, "21", &supplied, "EUR").is_err());
        assert!(normalize_comparatives(&lines, "21", &[balance(18, "-1")], "EUR").is_err());
        assert!(
            normalize_comparatives(&lines, "", &[balance(21, "-1")], "EUR").is_err(),
            "only the selected transit line may be negative"
        );
        assert!(
            normalize_comparatives(&lines, "21", &[balance(18, "1"), balance(18, "1")], "EUR")
                .is_err()
        );
        assert!(normalize_comparatives(&lines, "21", &[balance(1, "1")], "EUR").is_err());
    }

    #[test]
    fn income_report_excludes_vat_and_includes_signed_corrections_and_closing_expenses() {
        let category = |id: &str, amount: &str| api::PostingLine {
            target: api::LineTarget::Category as i32,
            category_id: id.into(),
            amount_accounting: eur(amount),
            ..Default::default()
        };
        let row = |id: &str, kind: api::CategoryKind, line: &str| api::Category {
            id: id.into(),
            name: format!("Category {id}"),
            kind: kind as i32,
            line_id: line.into(),
            archived: false,
            revision: "1".into(),
        };
        let workspace = api::Workspace {
            accounting_currency: "EUR".into(),
            form_lines: standard_form(),
            categories: vec![
                row("1", api::CategoryKind::Income, "2"),
                row("2", api::CategoryKind::Income, ""),
                row("3", api::CategoryKind::Expense, "10"),
            ],
            postings: vec![
                api::Posting {
                    lines: vec![
                        api::PostingLine {
                            target: api::LineTarget::CashAccount as i32,
                            item_id: "1".into(),
                            amount_accounting: Some(amounts::money_to_proto(
                                &amounts::money("123", "EUR").unwrap(),
                            )),
                            ..Default::default()
                        },
                        category("1", "100"),
                        category("2", "23"),
                    ],
                    ..Default::default()
                },
                api::Posting {
                    lines: vec![category("1", "-20")],
                    ..Default::default()
                },
                api::Posting {
                    lines: vec![category("3", "30")],
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let (lines, categories) = income(&workspace).unwrap();
        // The category outside the tax base is reported but not in the result.
        assert_eq!(
            categories
                .iter()
                .map(|total| text(&total.amount_accounting))
                .collect::<Vec<_>>(),
            ["80.00", "23.00", "30.00"]
        );
        assert_eq!(amount(&lines, 4), dec!(80));
        assert_eq!(amount(&lines, 11), dec!(30));
        assert_eq!(amount(&lines, 12), dec!(50));
        assert_eq!(lines.len(), 12);
        assert_eq!(lines.last().unwrap().form_row, 12);
    }

    fn class(id: &str, line: u32) -> api::BookClass {
        api::BookClass {
            id: id.into(),
            book: api::ClassBook::Register as i32,
            line_id: line.to_string(),
            ..Default::default()
        }
    }

    #[test]
    fn overdrafts_are_liabilities_and_inventory_subtotals_are_not_counted_twice() {
        let register = |class: &str, value: &str| api::RegisterItem {
            class_id: class.into(),
            value_accounting: eur(value),
            ..Default::default()
        };
        let mut workspace = api::Workspace {
            accounting_currency: "EUR".into(),
            form_lines: standard_form(),
            settings: Some(api::Settings {
                transit_line_id: "21".into(),
                ..Default::default()
            }),
            cash_accounts: vec![api::CashAccount {
                kind: api::CashAccountKind::Bank as i32,
                line_id: "19".into(),
                overdraft_line_id: "35".into(),
                balance_accounting: eur("-10"),
                ..Default::default()
            }],
            register_items: vec![
                register("1", "100"),
                register("2", "20"),
                register("3", "5"),
            ],
            classes: vec![class("1", 28), class("2", 27), class("3", 23)],
            ..Default::default()
        };
        let lines = assets(&workspace, amounts::money("7", "EUR").unwrap(), None).unwrap();
        assert_eq!(amount(&lines, 16), dec!(120));
        assert_eq!(amount(&lines, 19), Decimal::ZERO);
        assert_eq!(amount(&lines, 35), dec!(10));
        assert_eq!(amount(&lines, 22), dec!(127));
        assert_eq!(amount(&lines, 25), dec!(15));
        assert_eq!(amount(&lines, 26), dec!(112));
        assert_eq!(lines.len(), 21);
        assert_eq!(lines.last().unwrap().form_row, 21);
        assert!(
            lines
                .iter()
                .all(|line| line.previous_amount_accounting.is_none())
        );
        workspace.cash_accounts[0].overdraft_line_id.clear();
        assert!(
            assets(&workspace, amounts::money("7", "EUR").unwrap(), None).is_err(),
            "an overdraft needs its line"
        );
        workspace.cash_accounts[0].balance_accounting = eur("0");
        workspace.settings = None;
        assert!(
            assets(&workspace, amounts::money("7", "EUR").unwrap(), None).is_err(),
            "money in transit needs its line"
        );
        assert!(assets(&workspace, amounts::zero("EUR").unwrap(), None).is_ok());
    }

    #[test]
    fn previous_period_values_come_from_the_closed_snapshot() {
        let previous = api::Statements {
            assets_and_liabilities: vec![balance(18, "12.34")],
            ..Default::default()
        };
        let workspace = api::Workspace {
            accounting_currency: "EUR".into(),
            form_lines: standard_form(),
            ..Default::default()
        };
        let lines = assets(&workspace, amounts::zero("EUR").unwrap(), Some(&previous)).unwrap();
        let cash = lines.iter().find(|line| line.line_id == "18").unwrap();
        assert_eq!(text(&cash.previous_amount_accounting), "12.34");
        assert_eq!(text(&cash.amount_accounting), "0.00");
        assert_eq!(cash.label, "Line 18");
    }

    #[test]
    fn term_deposit_is_reported_once_in_the_selected_line() {
        let workspace = api::Workspace {
            accounting_currency: "EUR".into(),
            form_lines: standard_form(),
            cash_accounts: vec![api::CashAccount {
                kind: api::CashAccountKind::Bank as i32,
                line_id: "15".into(),
                balance_accounting: eur("10000"),
                ..Default::default()
            }],
            ..Default::default()
        };
        let lines = assets(&workspace, amounts::zero("EUR").unwrap(), None).unwrap();
        assert_eq!(amount(&lines, 15), dec!(10000));
        assert_eq!(amount(&lines, 19), Decimal::ZERO);
        assert_eq!(amount(&lines, 22), dec!(10000));
    }
}
