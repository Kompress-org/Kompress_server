use std::collections::BTreeMap;

use common::proto::komp_ac::single_entry_accounting as api;
use rust_decimal::Decimal;
use sqlx::PgConnection;
use tonic::Status;

use super::{books, model, storage};

type Totals = BTreeMap<api::StatementItem, Decimal>;

fn add(totals: &mut Totals, item: api::StatementItem, amount: Decimal) -> Result<(), Status> {
    let prior = totals.entry(item).or_default();
    *prior = model::add(*prior, amount)?;
    Ok(())
}

fn subtotal(
    totals: &mut Totals,
    item: api::StatementItem,
    parts: &[api::StatementItem],
) -> Result<(), Status> {
    let amount = parts.iter().try_fold(Decimal::ZERO, |sum, part| {
        model::add(sum, *totals.get(part).unwrap_or(&Decimal::ZERO))
    })?;
    totals.insert(item, amount);
    Ok(())
}

fn lines(
    totals: &Totals,
    previous: Option<&[api::StatementLine]>,
    items: &[api::StatementItem],
) -> Vec<api::StatementLine> {
    items
        .iter()
        .enumerate()
        .map(|(index, item)| api::StatementLine {
            item: *item as i32,
            form_row: index as i32 + 1,
            amount_eur: totals
                .get(item)
                .unwrap_or(&Decimal::ZERO)
                .normalize()
                .to_string(),
            previous_amount_eur: previous
                .map(|lines| {
                    lines
                        .iter()
                        .find(|line| line.item == *item as i32)
                        .map(|line| line.amount_eur.clone())
                        .unwrap_or_else(|| "0".into())
                })
                .unwrap_or_default(),
        })
        .collect()
}

fn income(
    workspace: &api::Workspace,
) -> Result<(Vec<api::StatementLine>, Vec<api::Allocation>), Status> {
    use api::StatementItem as Item;
    let mut categories = BTreeMap::new();
    for entry in &workspace.entries {
        for allocation in model::allocations(&entry.allocations)? {
            let value = categories
                .entry(allocation.category)
                .or_insert(Decimal::ZERO);
            *value = model::add(*value, allocation.amount)?;
        }
    }
    let mut totals = Totals::new();
    for (category, amount) in &categories {
        let item = match category {
            api::TaxCategory::GoodsSales => Item::GoodsSales,
            api::TaxCategory::ProductsAndServices => Item::ProductsAndServices,
            api::TaxCategory::OtherTaxableIncome => Item::OtherIncome,
            api::TaxCategory::StockPurchases => Item::StockPurchases,
            api::TaxCategory::Services => Item::Services,
            api::TaxCategory::Wages => Item::Wages,
            api::TaxCategory::InsuranceAndContributions => Item::InsuranceAndContributions,
            api::TaxCategory::SocialFund => Item::SocialFundExpense,
            api::TaxCategory::OtherDeductibleExpense => Item::OtherExpense,
            api::TaxCategory::NonTaxableIncome | api::TaxCategory::NonDeductibleExpense => continue,
            api::TaxCategory::Unspecified => {
                return Err(Status::data_loss(
                    "An entry has an unspecified tax classification",
                ));
            }
        };
        add(&mut totals, item, *amount)?;
    }
    subtotal(
        &mut totals,
        Item::TotalIncome,
        &[
            Item::GoodsSales,
            Item::ProductsAndServices,
            Item::OtherIncome,
        ],
    )?;
    subtotal(
        &mut totals,
        Item::TotalExpense,
        &[
            Item::StockPurchases,
            Item::Services,
            Item::Wages,
            Item::InsuranceAndContributions,
            Item::SocialFundExpense,
            Item::OtherExpense,
        ],
    )?;
    let difference = model::subtract(totals[&Item::TotalIncome], totals[&Item::TotalExpense])?;
    totals.insert(Item::IncomeLessExpense, difference);
    let allocations = categories
        .into_iter()
        .map(|(category, amount)| model::Allocation { category, amount }.to_proto())
        .collect();
    Ok((
        lines(
            &totals,
            None,
            &[
                Item::GoodsSales,
                Item::ProductsAndServices,
                Item::OtherIncome,
                Item::TotalIncome,
                Item::StockPurchases,
                Item::Services,
                Item::Wages,
                Item::InsuranceAndContributions,
                Item::SocialFundExpense,
                Item::OtherExpense,
                Item::TotalExpense,
                Item::IncomeLessExpense,
            ],
        ),
        allocations,
    ))
}

pub(super) fn register_statement_item(kind: api::RegisterKind) -> Result<api::StatementItem, Status> {
    use api::StatementItem as Item;
    Ok(match kind {
        api::RegisterKind::TangibleAsset => Item::TangibleAssets,
        api::RegisterKind::IntangibleAsset => Item::IntangibleAssets,
        api::RegisterKind::FinancialAsset => Item::FinancialAssets,
        api::RegisterKind::InventoryMaterials => Item::InventoryMaterials,
        api::RegisterKind::InventoryGoods => Item::InventoryGoods,
        api::RegisterKind::InventoryOther => Item::InventoryOther,
        api::RegisterKind::CashEquivalent => Item::Cash,
        api::RegisterKind::ShortTermFinancialAsset => Item::OtherShortTermFinancialAssets,
        api::RegisterKind::SocialFund | api::RegisterKind::VatPayable => Item::Payables,
        api::RegisterKind::VatReceivable => Item::Receivables,
        api::RegisterKind::ActiveValuationAdjustment => Item::ActiveValuationAdjustment,
        api::RegisterKind::PassiveValuationAdjustment => Item::PassiveValuationAdjustment,
        api::RegisterKind::Provision => Item::Provisions,
        api::RegisterKind::Unspecified => {
            return Err(Status::data_loss("A register has an unspecified kind"));
        }
    })
}

fn assets(
    workspace: &api::Workspace,
    transit: Decimal,
    previous: Option<&api::Statements>,
) -> Result<Vec<api::StatementLine>, Status> {
    use api::StatementItem as Item;
    let mut totals = Totals::new();
    for account in &workspace.cash_accounts {
        let amount = model::eur(&account.balance_eur)?;
        match model::choice::<api::CashAccountKind>(account.kind, "cash account kind")? {
            api::CashAccountKind::Cash => add(&mut totals, Item::Cash, amount)?,
            api::CashAccountKind::Bank if model::money(amount, "EUR")?.is_negative() => {
                add(&mut totals, Item::Loans, model::negate(amount, "EUR")?)?
            }
            api::CashAccountKind::Bank => add(&mut totals, books::cash_statement_item(api::CashAccountKind::Bank, account.statement_item)?, amount)?,
            api::CashAccountKind::Unspecified => {
                return Err(Status::data_loss("An account has an unspecified kind"));
            }
        }
    }
    for obligation in &workspace.obligations {
        let kind: api::ObligationKind = model::choice(obligation.kind, "obligation kind")?;
        let classification: api::ObligationClass =
            model::choice(obligation.classification, "obligation classification")?;
        let item = super::obligations::statement_item(kind, classification, obligation.statement_item)?;
        add(&mut totals, item, model::eur(&obligation.outstanding_eur)?)?;
    }
    for register in &workspace.register_items {
        let item = register_statement_item(model::choice(register.kind, "register kind")?)?;
        add(&mut totals, item, model::eur(&register.value_eur)?)?;
    }
    totals.insert(Item::TransfersInTransit, transit);
    asset_lines(totals, previous)
}

fn asset_lines(mut totals: Totals, previous: Option<&api::Statements>) -> Result<Vec<api::StatementLine>, Status> {
    use api::StatementItem as Item;
    subtotal(
        &mut totals,
        Item::Inventory,
        &[
            Item::InventoryMaterials,
            Item::InventoryGoods,
            Item::InventoryOther,
        ],
    )?;
    subtotal(
        &mut totals,
        Item::ShortTermFinancialAssets,
        &[
            Item::Cash,
            Item::BankBalances,
            Item::OtherShortTermFinancialAssets,
        ],
    )?;
    subtotal(
        &mut totals,
        Item::TotalAssets,
        &[
            Item::IntangibleAssets,
            Item::TangibleAssets,
            Item::FinancialAssets,
            Item::Inventory,
            Item::Receivables,
            Item::ShortTermFinancialAssets,
            Item::TransfersInTransit,
            Item::ActiveValuationAdjustment,
        ],
    )?;
    subtotal(
        &mut totals,
        Item::TotalLiabilities,
        &[
            Item::Provisions,
            Item::Payables,
            Item::Loans,
            Item::PassiveValuationAdjustment,
        ],
    )?;
    let difference = model::subtract(totals[&Item::TotalAssets], totals[&Item::TotalLiabilities])?;
    totals.insert(Item::AssetsLessLiabilities, difference);
    Ok(lines(
        &totals,
        previous.map(|value| value.assets_and_liabilities.as_slice()),
        &[
            Item::IntangibleAssets,
            Item::TangibleAssets,
            Item::FinancialAssets,
            Item::Inventory,
            Item::InventoryMaterials,
            Item::InventoryGoods,
            Item::InventoryOther,
            Item::Receivables,
            Item::ShortTermFinancialAssets,
            Item::Cash,
            Item::BankBalances,
            Item::OtherShortTermFinancialAssets,
            Item::TransfersInTransit,
            Item::ActiveValuationAdjustment,
            Item::TotalAssets,
            Item::Provisions,
            Item::Payables,
            Item::Loans,
            Item::PassiveValuationAdjustment,
            Item::TotalLiabilities,
            Item::AssetsLessLiabilities,
        ],
    ))
}

pub(super) async fn comparatives(connection: &mut PgConnection, schema: i64, period: i64) -> Result<Option<api::Comparatives>, Status> {
    let value: Option<serde_json::Value> = sqlx::query_scalar("SELECT balances FROM single_entry_comparatives_history WHERE schema_id = $1 AND period_id = $2 ORDER BY revision DESC LIMIT 1")
        .bind(schema).bind(period).fetch_optional(connection).await.map_err(crate::error::internal)?;
    value.map(serde_json::from_value).transpose().map_err(crate::error::internal)
}

fn normalize_comparatives(values: &[api::StatementLine]) -> Result<Vec<api::StatementLine>, Status> {
    use api::StatementItem as Item;
    let mut supplied = Totals::new();
    let mut totals = Totals::new();
    for line in values {
        let item = model::choice(line.item, "comparative statement item")?;
        let amount = model::eur(&line.amount_eur)?;
        if supplied.insert(item, amount).is_some() {
            return Err(Status::invalid_argument("A comparative statement item is repeated"));
        }
        match item {
            Item::IntangibleAssets | Item::TangibleAssets | Item::FinancialAssets | Item::InventoryMaterials
            | Item::InventoryGoods | Item::InventoryOther | Item::Receivables | Item::Cash | Item::BankBalances
            | Item::OtherShortTermFinancialAssets | Item::TransfersInTransit | Item::ActiveValuationAdjustment
            | Item::Provisions | Item::Payables | Item::Loans | Item::PassiveValuationAdjustment => {
                if model::money(amount, "EUR")?.is_negative() && item != Item::TransfersInTransit {
                    return Err(Status::invalid_argument("Comparative assets and liabilities must be nonnegative; use the appropriate liability category for an overdraft"));
                }
                totals.insert(item, amount);
            }
            Item::Inventory | Item::ShortTermFinancialAssets | Item::TotalAssets | Item::TotalLiabilities | Item::AssetsLessLiabilities => {}
            _ => return Err(Status::invalid_argument("Use an asset or liability statement item for comparative balances")),
        }
    }
    let result = asset_lines(totals, None)?;
    for line in &result {
        let item = model::choice(line.item, "comparative statement item")?;
        if let Some(amount) = supplied.get(&item) {
            if !model::money(*amount, "EUR")?.eq(&model::money(model::eur(&line.amount_eur)?, "EUR")?).map_err(Status::out_of_range)? {
                return Err(Status::invalid_argument("Comparative totals do not match the individual balances"));
            }
        }
    }
    Ok(result)
}

fn normalize_comparative_input(input: &mut api::Comparatives, starts_on: jiff::civil::Date) -> Result<(), Status> {
    input.source_reference = model::text(&input.source_reference, "previous statement reference or reason for omission", !input.omitted, 4096)?;
    if input.omitted {
        if !input.previous_starts_on.is_empty() || !input.previous_ends_on.is_empty() || !input.balances.is_empty() {
            return Err(Status::invalid_argument("Omitted comparatives cannot contain a previous period or balances"));
        }
        return Ok(());
    }
    let starts = model::date(&input.previous_starts_on, "previous period start")?;
    let ends = model::date(&input.previous_ends_on, "previous period end")?;
    if starts > ends || ends.tomorrow().map_err(|_| Status::out_of_range("Previous period end is out of range"))? != starts_on {
        return Err(Status::invalid_argument("The comparative period must immediately precede the initial period"));
    }
    input.balances = normalize_comparatives(&input.balances)?;
    Ok(())
}

pub(super) async fn save_comparatives(connection: &mut PgConnection, schema: i64, actor: uuid::Uuid, mut input: api::Comparatives) -> Result<api::Comparatives, Status> {
    use jiff_sqlx::ToSqlx;
    let period = storage::open_period(connection, schema, model::id(&input.period_id, "period")?).await?;
    let earlier: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM single_entry_periods WHERE schema_id = $1 AND starts_on < $2)")
        .bind(schema).bind(period.starts_on.to_sqlx()).fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
    if earlier { return Err(Status::failed_precondition("Later periods use this profile's closed statements as comparative figures")); }
    let current = comparatives(connection, schema, period.id).await?;
    let revision = current.as_ref().map(|value| value.revision.as_str()).unwrap_or("");
    if input.revision != revision { return Err(Status::aborted("Comparative balances changed; reload them before saving")); }
    normalize_comparative_input(&mut input, period.starts_on)?;
    let revision = model::optional_id(revision, "comparatives revision")?.unwrap_or(0)
        .checked_add(1).ok_or_else(|| Status::out_of_range("Comparatives revision exhausted"))?;
    input.revision = revision.to_string();
    sqlx::query("INSERT INTO single_entry_comparatives_history (schema_id, period_id, revision, balances, changed_by) VALUES ($1, $2, $3, $4, $5)")
        .bind(schema).bind(period.id).bind(revision).bind(serde_json::to_value(&input).map_err(crate::error::internal)?).bind(actor)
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
        let snapshot: Option<serde_json::Value> = sqlx::query_scalar(
            "SELECT statements FROM single_entry_periods WHERE schema_id = $1 AND id = $2",
        )
        .bind(schema)
        .bind(period_id)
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
    let row = sqlx::query(
        "SELECT COALESCE(SUM(CASE WHEN entry.kind IN ('opening_transfer', 'transfer_adjustment') OR original.kind IN ('opening_transfer', 'transfer_adjustment') THEN entry.amount_eur ELSE -entry.amount_eur END), 0) AS transit FROM single_entry_journal entry
         LEFT JOIN single_entry_journal original ON original.schema_id = entry.schema_id AND original.id = entry.reverses_entry_id
         WHERE entry.schema_id = $1 AND entry.booked_on <= $2
           AND (entry.kind IN ('transfer_out', 'transfer_in', 'opening_transfer', 'transfer_adjustment') OR original.kind IN ('transfer_out', 'transfer_in', 'opening_transfer', 'transfer_adjustment'))",
    ).bind(schema).bind(period.ends_on.to_sqlx()).fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
    let transit = storage::amount(&row, "transit")?;
    let previous: Option<serde_json::Value> = sqlx::query_scalar("SELECT statements FROM single_entry_periods WHERE schema_id = $1 AND ends_on < $2 ORDER BY ends_on DESC LIMIT 1")
        .bind(schema).bind(period.starts_on.to_sqlx()).fetch_optional(&mut *connection).await.map_err(crate::error::internal)?.flatten();
    let mut previous: Option<api::Statements> = previous
        .map(serde_json::from_value)
        .transpose()
        .map_err(crate::error::internal)?;
    if previous.is_none() {
        if let Some(imported) = workspace.comparatives.as_ref().filter(|value| !value.omitted) {
            previous = Some(api::Statements {
                period: Some(api::Period { starts_on: imported.previous_starts_on.clone(), ends_on: imported.previous_ends_on.clone(), ..Default::default() }),
                assets_and_liabilities: imported.balances.clone(),
                ..Default::default()
            });
        }
    }
    let (income_and_expenses, tax_categories) = income(&workspace)?;
    let assets_and_liabilities = assets(&workspace, transit, previous.as_ref())?;
    let mut cash = Decimal::ZERO;
    let mut bank = Decimal::ZERO;
    for account in &workspace.cash_accounts {
        let amount = model::eur(&account.balance_eur)?;
        if model::choice::<api::CashAccountKind>(account.kind, "cash account kind")?
            == api::CashAccountKind::Cash
        {
            cash = model::add(cash, amount)?;
        } else {
            bank = model::add(bank, amount)?;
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
        tax_categories,
        cash_balance_eur: cash.normalize().to_string(),
        bank_balance_eur: bank.normalize().to_string(),
        transfers_in_transit_eur: transit.normalize().to_string(),
        generated_at: String::new(),
        r#final: false,
        fingerprint: String::new(),
    };
    // Include immutable evidence and obligation revisions so zero-net corrections also invalidate a preview.
    result.fingerprint = storage::fingerprint(&(&result, &workspace))?;
    result.generated_at = jiff::Timestamp::now().to_string();
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn comparative_omission_is_explicit_and_does_not_mean_zero_balances() {
        let starts = "2026-01-01".parse().unwrap();
        let mut input = api::Comparatives { period_id: "1".into(), revision: "3".into(), omitted: true, source_reference: "New business".into(), ..Default::default() };
        normalize_comparative_input(&mut input, starts).unwrap();
        assert!(input.balances.is_empty());
        assert!(input.previous_starts_on.is_empty());
        assert!(input.previous_ends_on.is_empty());
        assert_eq!(input.revision, "3");
        input.balances.push(api::StatementLine { item: api::StatementItem::Cash as i32, amount_eur: "0".into(), ..Default::default() });
        assert!(normalize_comparative_input(&mut input, starts).is_err());
        input.balances.clear();
        input.previous_starts_on = "2025-01-01".into();
        input.previous_ends_on = "2025-12-31".into();
        assert!(normalize_comparative_input(&mut input, starts).is_err());
        input.omitted = false;
        normalize_comparative_input(&mut input, starts).unwrap();
        assert_eq!(input.balances.len(), 21);
        assert!(input.balances.iter().all(|line| line.amount_eur == "0"));
    }

    #[test]
    fn comparative_totals_are_calculated_without_double_counting_and_checked_when_supplied() {
        use api::StatementItem as Item;
        let line = |item: Item, value: &str| api::StatementLine { item: item as i32, amount_eur: value.into(), ..Default::default() };
        let mut supplied = vec![line(Item::Cash, "100"), line(Item::InventoryGoods, "300"), line(Item::TransfersInTransit, "-10"), line(Item::Loans, "500")];
        let result = normalize_comparatives(&supplied).unwrap();
        assert_eq!(amount(&result, Item::TotalAssets), dec!(390));
        assert_eq!(amount(&result, Item::TotalLiabilities), dec!(500));
        assert_eq!(amount(&result, Item::AssetsLessLiabilities), dec!(-110));
        assert_eq!(normalize_comparatives(&result).unwrap(), result);
        supplied.push(line(Item::TotalAssets, "400"));
        assert!(normalize_comparatives(&supplied).is_err());
        assert!(normalize_comparatives(&[line(Item::Cash, "-1")]).is_err());
        assert!(normalize_comparatives(&[line(Item::Cash, "1"), line(Item::Cash, "1")]).is_err());
        assert!(normalize_comparatives(&[line(Item::GoodsSales, "1")]).is_err());
    }

    fn amount(lines: &[api::StatementLine], item: api::StatementItem) -> Decimal {
        model::eur(
            &lines
                .iter()
                .find(|line| line.item == item as i32)
                .unwrap()
                .amount_eur,
        )
        .unwrap()
    }

    #[test]
    fn income_report_excludes_vat_and_includes_signed_corrections_and_closing_expenses() {
        let workspace = api::Workspace {
            entries: vec![
                api::JournalEntry {
                    allocations: vec![
                        model::Allocation {
                            category: api::TaxCategory::ProductsAndServices,
                            amount: dec!(100),
                        }
                        .to_proto(),
                        model::Allocation {
                            category: api::TaxCategory::NonTaxableIncome,
                            amount: dec!(23),
                        }
                        .to_proto(),
                    ],
                    ..Default::default()
                },
                api::JournalEntry {
                    allocations: vec![
                        model::Allocation {
                            category: api::TaxCategory::ProductsAndServices,
                            amount: dec!(-20),
                        }
                        .to_proto(),
                    ],
                    ..Default::default()
                },
                api::JournalEntry {
                    allocations: vec![
                        model::Allocation {
                            category: api::TaxCategory::OtherDeductibleExpense,
                            amount: dec!(30),
                        }
                        .to_proto(),
                    ],
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let (lines, _) = income(&workspace).unwrap();
        assert_eq!(amount(&lines, api::StatementItem::TotalIncome), dec!(80));
        assert_eq!(amount(&lines, api::StatementItem::TotalExpense), dec!(30));
        assert_eq!(
            amount(&lines, api::StatementItem::IncomeLessExpense),
            dec!(50)
        );
        assert_eq!(lines.last().unwrap().form_row, 12);
    }

    #[test]
    fn overdrafts_are_liabilities_and_inventory_subtotals_are_not_counted_twice() {
        let workspace = api::Workspace {
            cash_accounts: vec![api::CashAccount {
                kind: api::CashAccountKind::Bank as i32,
                balance_eur: "-10".into(),
                ..Default::default()
            }],
            register_items: vec![
                api::RegisterItem {
                    kind: api::RegisterKind::InventoryGoods as i32,
                    value_eur: "100".into(),
                    ..Default::default()
                },
                api::RegisterItem {
                    kind: api::RegisterKind::InventoryMaterials as i32,
                    value_eur: "20".into(),
                    ..Default::default()
                },
                api::RegisterItem {
                    kind: api::RegisterKind::SocialFund as i32,
                    value_eur: "5".into(),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let lines = assets(&workspace, dec!(7), None).unwrap();
        assert_eq!(amount(&lines, api::StatementItem::Inventory), dec!(120));
        assert_eq!(
            amount(&lines, api::StatementItem::BankBalances),
            Decimal::ZERO
        );
        assert_eq!(amount(&lines, api::StatementItem::Loans), dec!(10));
        assert_eq!(amount(&lines, api::StatementItem::TotalAssets), dec!(127));
        assert_eq!(
            amount(&lines, api::StatementItem::TotalLiabilities),
            dec!(15)
        );
        assert_eq!(
            amount(&lines, api::StatementItem::AssetsLessLiabilities),
            dec!(112)
        );
        assert_eq!(lines.last().unwrap().form_row, 21);
        assert!(lines.iter().all(|line| line.previous_amount_eur.is_empty()));
    }

    #[test]
    fn previous_period_values_come_from_the_closed_snapshot() {
        let previous = api::Statements {
            assets_and_liabilities: vec![api::StatementLine {
                item: api::StatementItem::Cash as i32,
                amount_eur: "12.34".into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let lines = assets(&api::Workspace::default(), Decimal::ZERO, Some(&previous)).unwrap();
        let cash = lines
            .iter()
            .find(|line| line.item == api::StatementItem::Cash as i32)
            .unwrap();
        assert_eq!(cash.previous_amount_eur, "12.34");
        assert_eq!(cash.amount_eur, "0");
    }

    #[test]
    fn term_deposit_is_reported_once_in_the_selected_category() {
        use api::StatementItem as Item;
        let workspace = api::Workspace {
            cash_accounts: vec![api::CashAccount {
                kind: api::CashAccountKind::Bank as i32,
                statement_item: Item::FinancialAssets as i32,
                balance_eur: "10000".into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let lines = assets(&workspace, Decimal::ZERO, None).unwrap();
        assert_eq!(amount(&lines, Item::FinancialAssets), dec!(10000));
        assert_eq!(amount(&lines, Item::BankBalances), Decimal::ZERO);
        assert_eq!(amount(&lines, Item::TotalAssets), dec!(10000));
    }
}
