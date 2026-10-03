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
    let difference = model::add(totals[&Item::TotalIncome], -totals[&Item::TotalExpense])?;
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
            api::CashAccountKind::Bank if amount < Decimal::ZERO => {
                add(&mut totals, Item::Loans, -amount)?
            }
            api::CashAccountKind::Bank => add(&mut totals, Item::BankBalances, amount)?,
            api::CashAccountKind::Unspecified => {
                return Err(Status::data_loss("An account has an unspecified kind"));
            }
        }
    }
    for obligation in &workspace.obligations {
        let kind: api::ObligationKind = model::choice(obligation.kind, "obligation kind")?;
        let classification: api::ObligationClass =
            model::choice(obligation.classification, "obligation classification")?;
        let item = match kind {
            api::ObligationKind::Receivable => Item::Receivables,
            api::ObligationKind::Payable if classification == api::ObligationClass::Loan => {
                Item::Loans
            }
            api::ObligationKind::Payable => Item::Payables,
            api::ObligationKind::Unspecified => {
                return Err(Status::data_loss("An obligation has an unspecified kind"));
            }
        };
        add(&mut totals, item, model::eur(&obligation.outstanding_eur)?)?;
    }
    for register in &workspace.register_items {
        let item = match model::choice::<api::RegisterKind>(register.kind, "register kind")? {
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
        };
        add(&mut totals, item, model::eur(&register.value_eur)?)?;
    }
    totals.insert(Item::TransfersInTransit, transit);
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
    let difference = model::add(totals[&Item::TotalAssets], -totals[&Item::TotalLiabilities])?;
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
        "SELECT COALESCE(-SUM(entry.amount_eur), 0) AS transit FROM single_entry_journal entry
         LEFT JOIN single_entry_journal original ON original.schema_id = entry.schema_id AND original.id = entry.reverses_entry_id
         WHERE entry.schema_id = $1 AND entry.booked_on <= $2
           AND (entry.kind IN ('transfer_out', 'transfer_in') OR original.kind IN ('transfer_out', 'transfer_in'))",
    ).bind(schema).bind(period.ends_on.to_sqlx()).fetch_one(&mut *connection).await.map_err(crate::error::internal)?;
    let transit = storage::amount(&row, "transit")?;
    let previous: Option<serde_json::Value> = sqlx::query_scalar("SELECT statements FROM single_entry_periods WHERE schema_id = $1 AND ends_on < $2 ORDER BY ends_on DESC LIMIT 1")
        .bind(schema).bind(period.starts_on.to_sqlx()).fetch_optional(&mut *connection).await.map_err(crate::error::internal)?.flatten();
    let previous: Option<api::Statements> = previous
        .map(serde_json::from_value)
        .transpose()
        .map_err(crate::error::internal)?;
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
}
