//! Read one document and calculate it, or show exactly what was saved when it was locked.
use super::*;
use crate::catalog::shared::{
    collection_route::{CollectionRoute, collection_route},
    column_mapping::load_table_column_mappings,
    link_paths, table_source::{self, TableSource, quote},
};
use crate::column_types::row_currency::{CurrencySources, currency_sql};
use crate::tables_data::row_locks;
use Role::*;
use common::iso_money::{IsoMoney, require_iso_currency_code};
use configuration::{Family, Fields};
use projection::Totals;
use rust_decimal::Decimal;
use sqlx::AssertSqlSafe;
use std::collections::BTreeMap;
use uuid::Uuid;
use vat_calculation::{Line, VatCategory, calculate};

#[derive(Clone, Debug)]
pub(super) struct Problem {
    pub key: &'static str,
    pub args: Vec<(&'static str, String)>,
}

impl Problem {
    pub fn status(&self) -> Status {
        crate::i18n::status_args(Code::FailedPrecondition, self.key, &self.args)
    }
}

#[derive(sqlx::FromRow)]
struct Input {
    id: i64,
    amount: Option<Decimal>,
    currency: Option<String>,
    rate: Option<Decimal>,
    category: Option<String>,
}

pub(super) struct Calculator {
    pub family: Family,
    pub fields: Fields,
    pub header: TableSource,
    pub summary: TableSource,
    pub route: CollectionRoute,
    pub lines: TableSource,
    rates: TableSource,
    line_currency: Option<String>,
    fixed_line_currency: Option<String>,
}

pub(super) enum Mode {
    Read,
    Review,
    Issued,
    Save(Option<Uuid>),
    Line(Option<Uuid>),
    Adopt(Option<Uuid>),
}

pub(super) enum Outcome {
    Calculated { result: Result<Totals, Problem>, replaces: bool },
    Locked,
    Missing,
}

impl Calculator {
    pub async fn load(tx: Tx<'_, '_>, family: Family) -> Result<Self, Status> {
        let fields = family.fields(tx).await?;
        let columns = load_table_column_mappings(&mut **tx, family.lines, &[]).await.map_err(internal)?;
        let amount = columns.iter().find(|c| c.physical_name == fields.physical[&Amount]).ok_or_else(invalid)?;
        let sources = CurrencySources::load(tx, family.lines, std::slice::from_ref(amount)).await?;
        let line_currency = currency_sql(&amount.row_currency, "item.", &sources)?;
        Ok(Self {
            route: collection_route(tx, family.lines, family.header).await?,
            header: table_source::load(&mut **tx, family.header).await?,
            summary: table_source::load(&mut **tx, family.summary).await?,
            lines: table_source::load(&mut **tx, family.lines).await?,
            rates: table_source::load(&mut **tx, family.rates).await?,
            line_currency,
            fixed_line_currency: amount.currency.clone(),
            fields,
            family,
        })
    }

    pub async fn name(&self, tx: Tx<'_, '_>, id: i64) -> Result<String, Status> {
        link_paths::row_label(tx, self.family.header, id).await
    }

    fn problem(&self, key: &'static str, role: Role) -> Problem {
        let table = match configuration::part(role) {
            configuration::Part::Lines => &self.lines,
            configuration::Part::Rates => &self.rates,
            _ => &self.header,
        };
        let mut field = format!("{}.{}", table.relation, self.fields.display[&role]);
        if role == Date && let Some(other) = self.fields.display.get(&DateFallback) {
            field = format!("{field} / {other}");
        }
        Problem { key, args: vec![("field", field)] }
    }

    /// Take the header lock before reading any lines. A waiting READ COMMITTED
    /// writer gets a new snapshot for the next statement. Serializable writers retry.
    pub async fn invoice(&self, tx: Tx<'_, '_>, id: i64, mode: Mode) -> Result<Outcome, Status> {
        let read = matches!(mode, Mode::Read | Mode::Review | Mode::Issued);
        let lock = if read { "" } else { "FOR NO KEY UPDATE" };
        let exists = sqlx::query_scalar::<_, i64>(AssertSqlSafe(format!(
            "SELECT id FROM {} WHERE id = $1 AND NOT deleted {lock}",
            self.header.physical_relation()
        )))
        .bind(id).fetch_optional(&mut **tx).await.map_err(internal)?;
        if exists.is_none() { return Ok(Outcome::Missing); }
        let fields = &self.fields;
        let totals = TOTALS.iter().filter_map(|role| fields.physical.get(role)).cloned().collect::<Vec<_>>();
        let editable = if read {
            row_locks::owners_editable_in_snapshot(tx, self.family.header, id).await?
        } else {
            row_locks::owners_editable(tx, self.family.header, id).await?
        };
        let open = editable && row_locks::columns_editable(tx, self.header.schema_id, self.family.header, id, &totals).await?;
        if !open && !read { return Ok(Outcome::Locked); }

        let fallback = if fields.physical.contains_key(&DateFallback) { fields.sql(DateFallback) } else { "NULL::date".into() };
        let currency = if self.family.fixed_currency.is_some() { "NULL::text".into() } else { fields.sql(Currency) };
        let parent = self.route.via.as_ref().map_or_else(|| "id".into(), |via| quote(&via.link));
        let (date, code, source): (Option<jiff_sqlx::Date>, Option<String>, Option<i64>) = sqlx::query_as(AssertSqlSafe(format!(
            "SELECT COALESCE({}, {fallback}), {currency}, {parent} FROM {} WHERE id = $1",
            fields.sql(Date), self.header.read_sql()
        )))
        .bind(id).fetch_one(&mut **tx).await.map_err(internal)?;
        let currency = self.family.fixed_currency.as_ref().or(code.as_ref()).and_then(|code| require_iso_currency_code(code).ok());
        let mut result = match currency {
            None => Err(self.problem("server-vat-currency", Currency)),
            Some(currency) if matches!(mode, Mode::Issued) || (!open && matches!(mode, Mode::Read)) =>
                projection::stored(tx, self, id).await?.saved(currency)
                .ok_or_else(|| self.problem("server-vat-locked-empty", Gross)),
            Some(currency) => self.compute(tx, source, date.map(|d| d.to_jiff()), currency).await?,
        };
        if matches!(mode, Mode::Review) && let Ok(totals) = &result
            && !projection::stored(tx, self, id).await?.matches(Some(totals))
        {
            let key = if open { "server-vat-refresh" } else { "server-vat-unlock" };
            result = Err(self.problem(key, Amount));
        }
        if let Err(problem) = &mut result {
            problem.args.push(("document", self.name(tx, id).await?));
        }
        let mut replaces = false;
        if !read {
            let stored = projection::stored(tx, self, id).await?;
            let values = result.as_ref().ok();
            if matches!(mode, Mode::Adopt(_)) { replaces = stored.loses(values); }
            projection::save(tx, self, id, values, &stored, mode).await?;
        }
        Ok(Outcome::Calculated { result, replaces })
    }

    async fn compute(
        &self, tx: Tx<'_, '_>, source: Option<i64>, date: Option<jiff::civil::Date>,
        currency: &'static common::money::iso::Currency,
    ) -> Result<Result<Totals, Problem>, Status> {
        let fields = &self.fields;
        let default_currency = self.fixed_line_currency.as_deref().unwrap_or(currency.iso_alpha_code);
        let mut query = sqlx::query_as::<_, Input>(AssertSqlSafe(format!(
            "SELECT id, {} AS amount, {} AS rate, {} AS category, {} AS currency
             FROM {} item WHERE {} = $1 AND NOT deleted ORDER BY id",
            fields.sql(Amount), fields.sql(Rate), fields.sql(Category), self.line_currency.as_deref().unwrap_or("$2::text"),
            self.lines.read_sql(), quote(&self.route.link)
        )))
        .bind(source);
        if self.line_currency.is_none() { query = query.bind(default_currency); }
        let inputs = query.fetch_all(&mut **tx).await.map_err(internal)?;
        if inputs.is_empty() { return Ok(Err(self.problem("server-vat-no-lines", Amount))); }
        let Some(day) = date else { return Ok(Err(self.problem("server-vat-header", Date))); };
        let mut lines = Vec::new();
        let mut reasons = BTreeMap::new();
        for input in inputs {
            let problem = |key, role| {
                let mut problem = self.problem(key, role);
                problem.args.push(("line", input.id.to_string()));
                problem
            };
            let Some(value) = input.amount else { return Ok(Err(problem("server-vat-incomplete", Amount))); };
            if input.currency.as_deref() != Some(currency.iso_alpha_code) {
                return Ok(Err(problem("server-vat-mixed", Amount)));
            }
            if value.normalize().scale() > currency.exponent {
                return Ok(Err(problem("server-vat-rounding", Amount)));
            }
            let category = match input.category.as_deref().map(str::trim).filter(|c| !c.is_empty()) {
                Some(code) => match VatCategory::parse(code) {
                    Some(category) => category,
                    None => return Ok(Err(problem("server-vat-category", Category))),
                },
                None if input.rate.is_some_and(|r| r > Decimal::ZERO) => VatCategory::Standard,
                None if input.rate.is_none() => return Ok(Err(problem("server-vat-incomplete", Rate))),
                None => return Ok(Err(problem("server-vat-incomplete", Category))),
            };
            if input.rate.is_none() && category != VatCategory::OutsideScope {
                return Ok(Err(problem("server-vat-incomplete", Rate)));
            }
            if !category.accepts_rate(input.rate) {
                return Ok(Err(problem("server-vat-pair", Rate)));
            }
            if let std::collections::btree_map::Entry::Vacant(slot) = reasons.entry((category, input.rate)) {
                match rates::valid(tx, &self.rates, fields, day, category, input.rate).await? {
                    Ok(reason) => { slot.insert(reason); }
                    Err(mut error) => {
                        error.args.push(("field", format!("{}.{}", self.rates.relation, fields.display[&RateValue])));
                        return Ok(Err(error));
                    }
                }
            }
            lines.push(Line { net: IsoMoney::from_decimal(value, currency), category, rate: input.rate });
        }
        Ok(calculate(currency, lines).map(|summary| Totals { summary, reasons })
            .map_err(|_| self.problem("server-vat-amount", Amount)))
    }
}
