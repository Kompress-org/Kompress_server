//! The profile's statement form, the counterpart of a double-entry report
//! definition. Detail lines collect the items assigned to them; totals add or
//! subtract other lines of their statement. Which items may feed which
//! section is fixed by the books; the lines, their labels, positions and
//! totals belong to the profile.

use std::collections::BTreeMap;

use common::proto::komp_ac::single_entry_accounting as api;
use sqlx::PgConnection;
use tonic::Status;
use uuid::Uuid;

use super::model::{self, StoredChoice};
use super::storage;
use crate::column_types::money::{self as amounts, IsoMoney, money_to_proto};

/// The statement whose detail lines a section holds.
pub(super) fn section_statement(section: api::LineSection) -> Option<api::Statement> {
    match section {
        api::LineSection::Income | api::LineSection::Expense => {
            Some(api::Statement::IncomeAndExpenses)
        }
        api::LineSection::Asset | api::LineSection::Liability => {
            Some(api::Statement::AssetsAndLiabilities)
        }
        api::LineSection::Unspecified => None,
    }
}

/// The sections whose lines the items of a class may feed. Register items may
/// be assets or liabilities; receivables and payables stay on their own side.
pub(super) fn class_sections(book: api::ClassBook) -> &'static [api::LineSection] {
    match book {
        api::ClassBook::Register => &[api::LineSection::Asset, api::LineSection::Liability],
        api::ClassBook::Receivable => &[api::LineSection::Asset],
        api::ClassBook::Payable | api::ClassBook::Unspecified => &[api::LineSection::Liability],
    }
}

/// The section an income or expense category feeds.
pub(super) fn category_section(kind: api::CategoryKind) -> api::LineSection {
    match kind {
        api::CategoryKind::Income => api::LineSection::Income,
        api::CategoryKind::Expense | api::CategoryKind::Unspecified => api::LineSection::Expense,
    }
}

/// The current detail line a save assigns, which must belong to one of the
/// sections.
pub(super) async fn assigned_line(
    connection: &mut PgConnection,
    schema: i64,
    value: &str,
    sections: &[api::LineSection],
    label: &str,
) -> Result<i64, Status> {
    let id = model::id(value, label)?;
    let line = storage::form_line(connection, schema, id).await?;
    if line.archived
        || !sections
            .iter()
            .any(|section| line.section == *section as i32)
    {
        return Err(Status::invalid_argument(format!(
            "Select a current statement form line suitable for the {label}"
        )));
    }
    Ok(id)
}

/// The current detail line a save may leave empty.
pub(super) async fn optional_line(
    connection: &mut PgConnection,
    schema: i64,
    value: &str,
    sections: &[api::LineSection],
    label: &str,
) -> Result<Option<i64>, Status> {
    if value.is_empty() {
        return Ok(None);
    }
    assigned_line(connection, schema, value, sections, label)
        .await
        .map(Some)
}

async fn referenced(connection: &mut PgConnection, schema: i64, id: i64) -> Result<bool, Status> {
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM single_entry_categories WHERE schema_id = $1 AND line_id = $2)
             OR EXISTS (SELECT 1 FROM single_entry_book_classes WHERE schema_id = $1 AND line_id = $2)
             OR EXISTS (SELECT 1 FROM single_entry_cash_accounts WHERE schema_id = $1 AND $2 IN (line_id, overdraft_line_id))
             OR EXISTS (SELECT 1 FROM single_entry_obligations WHERE schema_id = $1 AND line_id = $2)
             OR EXISTS (SELECT 1 FROM single_entry_form_line_parts part
                        JOIN single_entry_form_lines total ON total.schema_id = part.schema_id AND total.id = part.line_id
                        WHERE part.schema_id = $1 AND part.part_id = $2 AND NOT total.archived)
             OR EXISTS (SELECT 1 FROM single_entry_settings_history WHERE schema_id = $1 AND transit_line_id = $2
                        AND revision = (SELECT MAX(revision) FROM single_entry_settings_history WHERE schema_id = $1))",
    )
    .bind(schema)
    .bind(id)
    .fetch_one(connection)
    .await
    .map_err(crate::error::internal)
}

/// Rejects a total that would reach itself through its parts.
fn reject_cycle(lines: &BTreeMap<String, Vec<String>>, start: &str) -> Result<(), Status> {
    let mut pending: Vec<&str> = lines
        .get(start)
        .into_iter()
        .flatten()
        .map(String::as_str)
        .collect();
    let mut seen = Vec::new();
    while let Some(id) = pending.pop() {
        if id == start {
            return Err(Status::invalid_argument(
                "A total cannot include itself, also through other totals",
            ));
        }
        if seen.contains(&id) {
            continue;
        }
        seen.push(id);
        pending.extend(lines.get(id).into_iter().flatten().map(String::as_str));
    }
    Ok(())
}

/// Saves a line of the statement form. A line keeps its statement, section
/// and whether it is a total while anything refers to it, and is archived
/// only when nothing does. A changed label, position or total applies to open
/// periods; closed statements keep the form they were closed with.
pub(super) async fn save_form_line(
    connection: &mut PgConnection,
    schema: i64,
    actor: Uuid,
    request: api::SaveFormLineRequest,
) -> Result<api::FormLine, Status> {
    let input = request
        .line
        .ok_or_else(|| Status::invalid_argument("A statement form line is required"))?;
    let id = model::optional_id(&input.id, "statement form line")?;
    let statement: api::Statement = model::choice(input.statement, "statement")?;
    let label = model::text(&input.label, "line label", true, 512)?;
    if input.form_row <= 0 {
        return Err(Status::invalid_argument("A form row is a positive number"));
    }
    let section = if input.section == 0 {
        None
    } else {
        Some(model::choice::<api::LineSection>(
            input.section,
            "line section",
        )?)
    };
    match section {
        Some(section) if section_statement(section) != Some(statement) => {
            return Err(Status::invalid_argument(
                "Income and expense lines belong to the income statement, asset and liability lines to the statement of assets and liabilities",
            ));
        }
        Some(_) if !input.parts.is_empty() => {
            return Err(Status::invalid_argument(
                "A detail line collects its items and has no parts",
            ));
        }
        None if input.parts.is_empty() => {
            return Err(Status::invalid_argument(
                "A total adds or subtracts at least one line",
            ));
        }
        _ => {}
    }
    let lines = storage::form_lines(connection, schema).await?;
    let mut parts = Vec::with_capacity(input.parts.len());
    for part in &input.parts {
        let part_id = model::id(&part.line_id, "total part")?;
        if id == Some(part_id) || parts.iter().any(|(value, _)| *value == part_id) {
            return Err(Status::invalid_argument(
                "A total names each other line once and not itself",
            ));
        }
        let valid = lines.iter().any(|line| {
            line.id == part.line_id && !line.archived && line.statement == statement as i32
        });
        if !valid {
            return Err(Status::invalid_argument(
                "A total adds current lines of its own statement",
            ));
        }
        parts.push((part_id, part.subtract));
    }
    if let Some(id) = id {
        let previous = lines
            .iter()
            .find(|line| line.id == id.to_string())
            .ok_or_else(|| Status::not_found("Statement form line not found"))?;
        let reshaped = previous.statement != input.statement || previous.section != input.section;
        if (reshaped || input.archived) && referenced(connection, schema, id).await? {
            return Err(Status::failed_precondition(
                "A line in use keeps its statement and section and stays on the form; create another line",
            ));
        }
        let mut graph: BTreeMap<String, Vec<String>> = lines
            .iter()
            .map(|line| {
                (
                    line.id.clone(),
                    line.parts.iter().map(|part| part.line_id.clone()).collect(),
                )
            })
            .collect();
        graph.insert(
            id.to_string(),
            input
                .parts
                .iter()
                .map(|part| part.line_id.clone())
                .collect(),
        );
        reject_cycle(&graph, &id.to_string())?;
    }
    let row_taken = !input.archived
        && lines.iter().any(|line| {
            !line.archived
                && line.statement == statement as i32
                && line.form_row == input.form_row
                && line.id != input.id
        });
    if row_taken {
        return Err(Status::already_exists(
            "Another line of this statement has this form row",
        ));
    }
    let section = section.map(|value| value.storage());
    let id = if let Some(id) = id {
        // The revision is compared in the update itself so concurrent saves cannot both pass.
        let updated = sqlx::query(
            "UPDATE single_entry_form_lines SET statement = $3, form_row = $4, label = $5, section = $6, archived = $7
             WHERE schema_id = $1 AND id = $2 AND row_revision = $8",
        )
        .bind(schema).bind(id).bind(statement.storage()).bind(input.form_row).bind(&label).bind(section).bind(input.archived)
        .bind(model::id(&input.revision, "revision")?)
        .execute(&mut *connection).await.map_err(crate::error::internal)?;
        if updated.rows_affected() == 0 {
            return Err(crate::tables_data::status::row_stale(
                "This statement form line has changed; reload it before saving".into(),
            ));
        }
        sqlx::query(
            "DELETE FROM single_entry_form_line_parts WHERE schema_id = $1 AND line_id = $2",
        )
        .bind(schema)
        .bind(id)
        .execute(&mut *connection)
        .await
        .map_err(crate::error::internal)?;
        id
    } else {
        sqlx::query_scalar(
            "INSERT INTO single_entry_form_lines (schema_id, statement, form_row, label, section, archived) VALUES ($1, $2, $3, $4, $5, $6) RETURNING id",
        )
        .bind(schema).bind(statement.storage()).bind(input.form_row).bind(&label).bind(section).bind(input.archived)
        .fetch_one(&mut *connection).await.map_err(crate::error::internal)?
    };
    for (part, subtract) in parts {
        sqlx::query("INSERT INTO single_entry_form_line_parts (schema_id, line_id, part_id, subtract) VALUES ($1, $2, $3, $4)")
            .bind(schema).bind(id).bind(part).bind(subtract)
            .execute(&mut *connection).await.map_err(crate::error::internal)?;
    }
    let line = storage::form_line(connection, schema, id).await?;
    sqlx::query("INSERT INTO single_entry_form_line_history (schema_id, line_id, snapshot, changed_by) VALUES ($1, $2, $3, $4)")
        .bind(schema).bind(id).bind(serde_json::to_value(&line).map_err(crate::error::internal)?).bind(actor)
        .execute(connection).await.map_err(crate::error::internal)?;
    Ok(line)
}

struct Evaluation<'a> {
    lines: BTreeMap<&'a str, &'a api::FormLine>,
    details: &'a BTreeMap<String, IsoMoney>,
    amounts: BTreeMap<&'a str, IsoMoney>,
    path: Vec<&'a str>,
    currency: &'a str,
}

impl<'a> Evaluation<'a> {
    fn amount(&mut self, id: &'a str) -> Result<IsoMoney, Status> {
        if let Some(amount) = self.amounts.get(id) {
            return Ok(*amount);
        }
        if self.path.contains(&id) {
            return Err(Status::data_loss("A statement form total includes itself"));
        }
        let line = *self.lines.get(id).ok_or_else(|| {
            Status::data_loss("A statement form total names a line that is not on its statement")
        })?;
        self.path.push(id);
        let mut amount = amounts::zero(self.currency)?;
        if line.section != 0 {
            amount = self.details.get(id).copied().unwrap_or(amount);
        } else {
            for part in &line.parts {
                let value = self.amount(&part.line_id)?;
                amount = if part.subtract {
                    amounts::subtract(amount, value)?
                } else {
                    amounts::add(amount, value)?
                };
            }
        }
        self.path.pop();
        self.amounts.insert(id, amount);
        Ok(amount)
    }
}

/// The current lines of one statement from the amounts its detail lines
/// collect, keyed by line id. Each line carries its label and position, so a
/// closed statement keeps the form it was closed with. Amounts are in
/// `currency`, the profile accounting currency.
pub(super) fn evaluate(
    lines: &[api::FormLine],
    statement: api::Statement,
    details: &BTreeMap<String, IsoMoney>,
    previous: Option<&[api::StatementLine]>,
    currency: &str,
) -> Result<Vec<api::StatementLine>, Status> {
    let mut current: Vec<&api::FormLine> = lines
        .iter()
        .filter(|line| !line.archived && line.statement == statement as i32)
        .collect();
    current.sort_by_key(|line| line.form_row);
    let collected = |id: &String| {
        current
            .iter()
            .any(|line| line.id == *id && line.section != 0)
    };
    if !details.keys().all(collected) {
        return Err(Status::data_loss(
            "An item feeds a line that is not a detail line of its statement",
        ));
    }
    let mut evaluation = Evaluation {
        lines: current
            .iter()
            .copied()
            .map(|line| (line.id.as_str(), line))
            .collect(),
        details,
        amounts: BTreeMap::new(),
        path: Vec::new(),
        currency,
    };
    current
        .iter()
        .copied()
        .map(|line| {
            let previous_amount = previous
                .map(|values| {
                    values
                        .iter()
                        .find(|value| value.line_id == line.id)
                        .map(|value| amounts::read_money_proto_in(value.amount_accounting.as_ref(), currency))
                        .unwrap_or_else(|| amounts::zero(currency))
                        .map(|amount| money_to_proto(&amount))
                })
                .transpose()?;
            Ok(api::StatementLine {
                amount_accounting: Some(money_to_proto(&evaluation.amount(&line.id)?)),
                previous_amount_accounting: previous_amount,
                line_id: line.id.clone(),
                label: line.label.clone(),
                total: line.section == 0,
                form_row: line.form_row,
            })
        })
        .collect()
}

/// Adds an amount to the detail line it feeds.
pub(super) fn collect(
    details: &mut BTreeMap<String, IsoMoney>,
    line: &str,
    amount: IsoMoney,
) -> Result<(), Status> {
    let total = match details.get(line) {
        Some(total) => amounts::add(*total, amount)?,
        None => amount,
    };
    details.insert(line.to_string(), total);
    Ok(())
}

/// The standard Slovak form with line ids equal to their former item numbers.
#[cfg(test)]
pub(super) fn standard_form() -> Vec<api::FormLine> {
    use api::{LineSection as S, Statement as St};
    type Row = (u32, Option<api::LineSection>, &'static [(u32, bool)]);
    let income: [Row; 12] = [
        (1, Some(S::Income), &[]),
        (2, Some(S::Income), &[]),
        (3, Some(S::Income), &[]),
        (4, None, &[(1, false), (2, false), (3, false)]),
        (5, Some(S::Expense), &[]),
        (6, Some(S::Expense), &[]),
        (7, Some(S::Expense), &[]),
        (8, Some(S::Expense), &[]),
        (9, Some(S::Expense), &[]),
        (10, Some(S::Expense), &[]),
        (
            11,
            None,
            &[
                (5, false),
                (6, false),
                (7, false),
                (8, false),
                (9, false),
                (10, false),
            ],
        ),
        (12, None, &[(4, false), (11, true)]),
    ];
    let assets: [Row; 21] = [
        (13, Some(S::Asset), &[]),
        (14, Some(S::Asset), &[]),
        (15, Some(S::Asset), &[]),
        (16, None, &[(27, false), (28, false), (29, false)]),
        (27, Some(S::Asset), &[]),
        (28, Some(S::Asset), &[]),
        (29, Some(S::Asset), &[]),
        (17, Some(S::Asset), &[]),
        (30, None, &[(18, false), (19, false), (31, false)]),
        (18, Some(S::Asset), &[]),
        (19, Some(S::Asset), &[]),
        (31, Some(S::Asset), &[]),
        (21, Some(S::Asset), &[]),
        (32, Some(S::Asset), &[]),
        (
            22,
            None,
            &[
                (13, false),
                (14, false),
                (15, false),
                (16, false),
                (17, false),
                (30, false),
                (21, false),
                (32, false),
            ],
        ),
        (34, Some(S::Liability), &[]),
        (23, Some(S::Liability), &[]),
        (35, Some(S::Liability), &[]),
        (33, Some(S::Liability), &[]),
        (
            25,
            None,
            &[(34, false), (23, false), (35, false), (33, false)],
        ),
        (26, None, &[(22, false), (25, true)]),
    ];
    let statement = |rows: &[Row], kind: St| {
        rows.iter()
            .enumerate()
            .map(|(index, (id, section, parts))| api::FormLine {
                id: id.to_string(),
                revision: "1".into(),
                statement: kind as i32,
                form_row: index as i32 + 1,
                label: format!("Line {id}"),
                section: section.map_or(0, |value| value as i32),
                parts: parts
                    .iter()
                    .map(|(line, subtract)| api::FormLinePart {
                        line_id: line.to_string(),
                        subtract: *subtract,
                    })
                    .collect(),
                archived: false,
            })
            .collect::<Vec<_>>()
    };
    let mut lines = statement(&income, St::IncomeAndExpenses);
    lines.extend(statement(&assets, St::AssetsAndLiabilities));
    lines
}

#[cfg(test)]
mod tests {
    use super::*;

    fn amount(value: &Option<common::proto::komp_ac::common::Money>) -> &str {
        &value.as_ref().unwrap().amount
    }
    use rust_decimal::Decimal;
    use rust_decimal_macros::dec;

    fn eur(amount: Decimal) -> IsoMoney {
        IsoMoney::from_decimal(amount, rusty_money::iso::EUR)
    }

    fn detail(id: &str, row: i32, section: api::LineSection) -> api::FormLine {
        api::FormLine {
            id: id.into(),
            statement: section_statement(section).unwrap() as i32,
            form_row: row,
            label: format!("Line {id}"),
            section: section as i32,
            ..Default::default()
        }
    }

    fn total(
        id: &str,
        row: i32,
        statement: api::Statement,
        parts: &[(&str, bool)],
    ) -> api::FormLine {
        api::FormLine {
            id: id.into(),
            statement: statement as i32,
            form_row: row,
            label: format!("Total {id}"),
            parts: parts
                .iter()
                .map(|(line, subtract)| api::FormLinePart {
                    line_id: (*line).into(),
                    subtract: *subtract,
                })
                .collect(),
            ..Default::default()
        }
    }

    #[test]
    fn totals_add_and_subtract_lines_in_form_order() {
        use api::{LineSection as S, Statement as St};
        let lines = vec![
            total("9", 4, St::IncomeAndExpenses, &[("7", false), ("8", true)]),
            detail("7", 1, S::Income),
            detail("8", 2, S::Expense),
            total("10", 3, St::IncomeAndExpenses, &[("7", false)]),
            api::FormLine {
                archived: true,
                ..detail("11", 2, S::Income)
            },
            detail("12", 1, S::Asset),
        ];
        let details = BTreeMap::from([("7".to_string(), eur(dec!(100))), ("8".to_string(), eur(dec!(30)))]);
        let result = evaluate(&lines, St::IncomeAndExpenses, &details, None, "EUR").unwrap();
        assert_eq!(
            result
                .iter()
                .map(|line| line.line_id.as_str())
                .collect::<Vec<_>>(),
            ["7", "8", "10", "9"]
        );
        assert_eq!(
            result
                .iter()
                .map(|line| amount(&line.amount_accounting))
                .collect::<Vec<_>>(),
            ["100.00", "30.00", "100.00", "70.00"]
        );
        assert_eq!(
            result.iter().map(|line| line.total).collect::<Vec<_>>(),
            [false, false, true, true]
        );
        assert_eq!(result[3].label, "Total 9");
        assert!(
            result
                .iter()
                .all(|line| line.previous_amount_accounting.is_none())
        );
    }

    #[test]
    fn items_feed_only_current_detail_lines_of_their_statement() {
        use api::{LineSection as S, Statement as St};
        let lines = vec![
            detail("1", 1, S::Income),
            total("2", 2, St::IncomeAndExpenses, &[("1", false)]),
            detail("3", 1, S::Asset),
        ];
        for line in ["2", "3", "4"] {
            let details = BTreeMap::from([(line.to_string(), eur(dec!(1)))]);
            assert!(
                evaluate(&lines, St::IncomeAndExpenses, &details, None, "EUR").is_err(),
                "line {line}"
            );
        }
    }

    #[test]
    fn previous_amounts_follow_the_line_and_missing_ones_are_zero() {
        use api::LineSection as S;
        let lines = vec![detail("1", 1, S::Asset), detail("2", 2, S::Liability)];
        let previous = [api::StatementLine {
            line_id: "1".into(),
            amount_accounting: Some(money_to_proto(&amounts::money("12.34", "EUR").unwrap())),
            ..Default::default()
        }];
        let result = evaluate(
            &lines,
            api::Statement::AssetsAndLiabilities,
            &BTreeMap::new(),
            Some(&previous),
            "EUR",
        )
        .unwrap();
        assert_eq!(amount(&result[0].previous_amount_accounting), "12.34");
        assert_eq!(amount(&result[1].previous_amount_accounting), "0.00");
        assert_eq!(amount(&result[0].amount_accounting), "0.00");
    }

    #[test]
    fn stored_circular_totals_are_reported_and_new_ones_rejected() {
        let lines = vec![
            total(
                "1",
                1,
                api::Statement::AssetsAndLiabilities,
                &[("2", false)],
            ),
            total(
                "2",
                2,
                api::Statement::AssetsAndLiabilities,
                &[("1", false)],
            ),
        ];
        assert!(
            evaluate(
                &lines,
                api::Statement::AssetsAndLiabilities,
                &BTreeMap::new(),
                None,
                "EUR"
            )
            .is_err()
        );
        let graph = BTreeMap::from([
            ("1".to_string(), vec!["2".to_string()]),
            ("2".to_string(), vec!["3".to_string()]),
            ("3".to_string(), vec![]),
        ]);
        assert!(reject_cycle(&graph, "1").is_ok());
        let mut circular = graph.clone();
        circular.insert("3".into(), vec!["1".into()]);
        assert!(reject_cycle(&circular, "1").is_err());
    }

    #[test]
    fn standard_form_evaluates_both_statements() {
        let lines = standard_form();
        let income = evaluate(
            &lines,
            api::Statement::IncomeAndExpenses,
            &BTreeMap::new(),
            None,
            "EUR",
        )
        .unwrap();
        let assets = evaluate(
            &lines,
            api::Statement::AssetsAndLiabilities,
            &BTreeMap::new(),
            None,
            "EUR",
        )
        .unwrap();
        assert_eq!((income.len(), assets.len()), (12, 21));
    }

    #[test]
    fn sections_keep_items_on_their_side() {
        assert_eq!(
            class_sections(api::ClassBook::Receivable),
            [api::LineSection::Asset]
        );
        assert_eq!(
            class_sections(api::ClassBook::Payable),
            [api::LineSection::Liability]
        );
        assert_eq!(class_sections(api::ClassBook::Register).len(), 2);
        assert_eq!(
            category_section(api::CategoryKind::Income),
            api::LineSection::Income
        );
        assert_eq!(
            section_statement(api::LineSection::Liability),
            Some(api::Statement::AssetsAndLiabilities)
        );
        assert_eq!(section_statement(api::LineSection::Unspecified), None);
    }
}
