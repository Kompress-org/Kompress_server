//! One document: its current inputs, the calculation, and the comparison with what is stored.
use super::*;
use crate::catalog::shared::{link_paths, table_source::{self, TableSource}};
use crate::tables_data::row_locks;
use Role::*;
use common::iso_money::{IsoMoney, require_iso_currency_code};
use configuration::{Family, Fields};
use projection::Totals;
use rust_decimal::Decimal;
use sqlx::AssertSqlSafe;
use std::collections::{BTreeMap, BTreeSet};
use uuid::Uuid;
use vat_calculation::{Line, VatCategory, calculate};

/// Why a document has no totals. Kept apart from database failures, which always end the write.
#[derive(Clone, Debug)]
pub(super) struct Problem {
    pub key: &'static str,
    pub args: Vec<(&'static str, String)>,
}
impl Problem {
    fn new(key: &'static str, args: &[(&'static str, String)]) -> Self {
        Self { key, args: args.to_vec() }
    }
    fn status(mut self, code: Code, document: String) -> Status {
        self.args.push(("document", document));
        crate::i18n::status_args(code, self.key, &self.args)
    }
}

pub(super) enum Outcome {
    Complete(Totals),
    /// Something is still to be filled in. The document has no totals and cannot be issued.
    Incomplete(Problem),
    /// The values contradict each other or the rates table. An edit of the document that causes
    /// this is refused. A change somewhere else leaves the document without totals, as failed.
    Invalid(Problem),
}

#[derive(sqlx::FromRow)]
struct Input {
    id: i64,
    amount: Option<Decimal>,
    rate: Option<Decimal>,
    category: Option<String>,
}

pub(super) struct Inputs {
    date: Option<jiff::civil::Date>,
    currency: Option<String>,
    lines: Vec<Input>,
}
impl Inputs {
    /// Equal digests mean equal VAT data, whatever else on the document changed.
    fn digest(&self) -> Result<String, Status> {
        let number = |value: Option<Decimal>| value.map(|v| v.normalize().to_string());
        let lines = self.lines.iter()
            .map(|line| (number(line.amount), number(line.rate), &line.category))
            .collect::<Vec<_>>();
        let data = serde_json::to_vec(&(self.date.map(|day| day.to_string()), &self.currency, lines)).map_err(internal)?;
        Ok(crate::digest::sha256_hex(&data))
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Rates {
    /// Every category and rate must be in the rates table for the document's day.
    Check,
    /// The rates were checked when the values were entered.
    Trust,
}

/// The tables and columns of one configured document type.
pub(super) struct Calculator {
    pub family: Family,
    pub fields: Fields,
    pub header: TableSource,
    pub summary: TableSource,
    lines: TableSource,
    rates: TableSource,
}

/// What switching VAT on does to one existing document.
pub(super) enum Adopted {
    Unchanged,
    Replaced,
    Uncalculable { problem: Problem, clears: bool },
    Locked,
}

impl Calculator {
    pub async fn load(tx: Tx<'_, '_>, family: Family) -> Result<Self, Status> {
        Ok(Self {
            fields: family.fields(tx).await?,
            header: table_source::load(&mut **tx, family.header).await?,
            summary: table_source::load(&mut **tx, family.summary).await?,
            lines: table_source::load(&mut **tx, family.lines).await?,
            rates: table_source::load(&mut **tx, family.rates).await?,
            family,
        })
    }

    pub async fn name(&self, tx: Tx<'_, '_>, id: i64) -> Result<String, Status> {
        link_paths::row_label(tx, self.family.header, id).await
    }

    /// Locks the header first, so that a READ COMMITTED writer reads the lines a
    /// concurrent writer committed while this one waited.
    async fn inputs(&self, tx: Tx<'_, '_>, id: i64) -> Result<Option<Inputs>, Status> {
        let locked: Option<i64> = sqlx::query_scalar(AssertSqlSafe(format!(
            "SELECT id FROM {} WHERE id = $1 AND NOT deleted FOR NO KEY UPDATE",
            self.header.physical_relation()
        )))
        .bind(id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(internal)?;
        if locked.is_none() {
            return Ok(None);
        }
        let fields = &self.fields;
        let fallback = if fields.physical.contains_key(&DateFallback) { fields.sql(DateFallback) } else { "NULL::date".into() };
        let currency = if self.family.fixed_currency.is_some() { "NULL::text".into() } else { fields.sql(Currency) };
        let (date, currency): (Option<jiff_sqlx::Date>, Option<String>) = sqlx::query_as(AssertSqlSafe(format!(
            "SELECT COALESCE({}, {fallback}), {currency} FROM {} WHERE id = $1",
            fields.sql(Date),
            self.header.read_sql()
        )))
        .bind(id)
        .fetch_one(&mut **tx)
        .await
        .map_err(internal)?;
        let lines = sqlx::query_as(AssertSqlSafe(format!(
            "SELECT id, {} AS amount, {} AS rate, {} AS category FROM {} WHERE {} = $1 AND NOT deleted ORDER BY id",
            fields.sql(Amount),
            fields.sql(Rate),
            fields.sql(Category),
            self.lines.read_sql(),
            fields.sql(Owner)
        )))
        .bind(id)
        .fetch_all(&mut **tx)
        .await
        .map_err(internal)?;
        Ok(Some(Inputs {
            date: date.map(|day| day.to_jiff()),
            currency: self.family.fixed_currency.clone().or(currency.filter(|code| !code.trim().is_empty())),
            lines,
        }))
    }

    fn missing_header(&self, role: Role) -> Problem {
        let mut field = self.fields.display[&role].clone();
        if role == Date && let Some(other) = self.fields.display.get(&DateFallback) {
            field = format!("{field} / {other}");
        }
        Problem::new("server-vat-header", &[("field", field)])
    }

    async fn compute(&self, tx: Tx<'_, '_>, inputs: &Inputs, check: Rates) -> Result<Outcome, Status> {
        let Some(currency) = &inputs.currency else {
            return Ok(Outcome::Incomplete(self.missing_header(Currency)));
        };
        let Ok(currency) = require_iso_currency_code(currency) else {
            return Ok(Outcome::Invalid(Problem::new("server-vat-currency", &[("currency", currency.clone())])));
        };
        let missing = |line: &Input, role| {
            Problem::new("server-vat-incomplete", &[("line", line.id.to_string()), ("field", self.fields.display[&role].clone())])
        };
        let mut lines = Vec::new();
        let mut reasons = BTreeMap::new();
        let mut incomplete = None;
        for input in &inputs.lines {
            let Some(code) = input.category.as_deref().filter(|code| !code.trim().is_empty()) else {
                incomplete.get_or_insert_with(|| missing(input, Category));
                continue;
            };
            let Some(category) = VatCategory::parse(code) else {
                return Ok(Outcome::Invalid(Problem::new(
                    "server-vat-category",
                    &[("line", input.id.to_string()), ("category", code.into())],
                )));
            };
            if input.rate.is_none() && category != VatCategory::OutsideScope {
                incomplete.get_or_insert_with(|| missing(input, Rate));
                continue;
            }
            if !category.accepts_rate(input.rate) {
                return Ok(Outcome::Invalid(Problem::new(
                    "server-vat-pair",
                    &[("line", input.id.to_string()), ("category", code.into())],
                )));
            }
            if check == Rates::Check
                && let Some(day) = inputs.date
                && let std::collections::btree_map::Entry::Vacant(slot) = reasons.entry((category, input.rate))
            {
                match rates::valid(tx, &self.rates, &self.fields, day, category, input.rate).await? {
                    Ok(reason) => { slot.insert(reason); }
                    Err(problem) => return Ok(Outcome::Invalid(problem)),
                }
            }
            let Some(value) = input.amount else {
                incomplete.get_or_insert_with(|| missing(input, Amount));
                continue;
            };
            lines.push(Line { net: IsoMoney::from_decimal(value, currency), category, rate: input.rate });
        }
        if let Some(problem) = incomplete {
            return Ok(Outcome::Incomplete(problem));
        }
        if inputs.date.is_none() && !lines.is_empty() {
            return Ok(Outcome::Incomplete(self.missing_header(Date)));
        }
        Ok(match calculate(currency, lines) {
            Ok(summary) => Outcome::Complete(Totals { summary, reasons }),
            Err(_) => Outcome::Invalid(Problem::new("server-vat-amount", &[])),
        })
    }

    /// Whether locks let a change made somewhere else still reach the document.
    pub async fn open(&self, tx: Tx<'_, '_>, id: i64) -> Result<bool, Status> {
        let totals = TOTALS.iter().filter_map(|role| self.fields.physical.get(role)).cloned().collect::<Vec<_>>();
        Ok(row_locks::owners_editable(&mut **tx, self.family.header, id).await?
            && row_locks::columns_editable(&mut **tx, self.header.schema_id, self.family.header, id, &totals).await?)
    }

    /// Without a digest the document is calculated as soon as it is unlocked or saved.
    async fn remember(&self, tx: Tx<'_, '_>, id: i64, digest: Option<&str>, failed: bool) -> Result<(), Status> {
        sqlx::query(
            "INSERT INTO vat_records (header, record, digest, failed) VALUES ($1, $2, $3, $4)
             ON CONFLICT (header, record) DO UPDATE SET digest = EXCLUDED.digest, failed = EXCLUDED.failed",
        )
        .bind(self.family.header)
        .bind(id)
        .bind(digest)
        .bind(failed)
        .execute(&mut **tx)
        .await
        .map_err(internal)?;
        Ok(())
    }

    async fn known(&self, tx: Tx<'_, '_>, id: i64) -> Result<Option<(Option<String>, bool)>, Status> {
        sqlx::query_as("SELECT digest, failed FROM vat_records WHERE header = $1 AND record = $2 FOR UPDATE")
            .bind(self.family.header)
            .bind(id)
            .fetch_optional(&mut **tx)
            .await
            .map_err(internal)
    }

    /// Recalculates a marked document if its VAT data really changed. `edited` says that
    /// the write changed the document or its lines themselves, so it may be refused.
    pub async fn settle(&self, tx: Tx<'_, '_>, id: i64, edited: bool, actor: Option<Uuid>) -> Result<(), Status> {
        let Some(inputs) = self.inputs(tx, id).await? else { return Ok(()) };
        let digest = inputs.digest()?;
        let known = self.known(tx, id).await?;
        let failed = known.as_ref().is_some_and(|(_, failed)| *failed);
        if !failed && matches!(&known, Some((Some(known), _)) if *known == digest) {
            return Ok(());
        }
        // While a calculation is due, any save of the document marks it, and a failed one is
        // marked by the rates list too. So neither proves an edit.
        let due = matches!(known, Some((None, _)));
        let edited = edited && !due && !failed;
        if edited {
            // The lock refuses an edit by name, a lock of single columns when the totals are saved.
            row_locks::guard_owner_chain(tx, self.family.header, BTreeSet::from([id])).await?;
        } else if !self.open(tx, id).await? {
            // A locked document keeps the values it was locked with until it is unlocked.
            if !due {
                self.remember(tx, id, None, failed).await?;
            }
            return Ok(());
        }
        let (totals, failed) = match self.compute(tx, &inputs, Rates::Check).await? {
            Outcome::Complete(totals) => (Some(totals), false),
            Outcome::Incomplete(_) => (None, false),
            Outcome::Invalid(problem) if edited => {
                let name = self.name(tx, id).await?;
                return Err(problem.status(Code::InvalidArgument, name));
            }
            // Without totals, so a document that failed before can be corrected line by line.
            Outcome::Invalid(_) => (None, true),
        };
        self.remember(tx, id, Some(&digest), failed).await?;
        projection::save(tx, self, id, totals.as_ref(), actor).await
    }

    /// Takes over a document that existed before VAT was switched on.
    pub async fn adopt(&self, tx: Tx<'_, '_>, id: i64, actor: Option<Uuid>) -> Result<Adopted, Status> {
        let Some(inputs) = self.inputs(tx, id).await? else { return Ok(Adopted::Unchanged) };
        let digest = inputs.digest()?;
        if !self.open(tx, id).await? {
            self.remember(tx, id, None, false).await?;
            return Ok(Adopted::Locked);
        }
        let (totals, problem) = match self.compute(tx, &inputs, Rates::Check).await? {
            Outcome::Complete(totals) => (Some(totals), None),
            Outcome::Incomplete(problem) => (None, Some((problem, false))),
            Outcome::Invalid(problem) => (None, Some((problem, true))),
        };
        let replaces = projection::stored(tx, self, id).await?.loses(totals.as_ref());
        self.remember(tx, id, Some(&digest), problem.as_ref().is_some_and(|(_, failed)| *failed)).await?;
        projection::save(tx, self, id, totals.as_ref(), actor).await?;
        Ok(match problem {
            Some((problem, _)) => Adopted::Uncalculable { problem, clears: replaces },
            None if replaces => Adopted::Replaced,
            None => Adopted::Unchanged,
        })
    }

    /// The caller has locked the reviewed rows. Only a document with a successful calculation
    /// for the very same values keeps its rates if the rates list changed.
    pub async fn check_issue(&self, tx: Tx<'_, '_>, id: i64) -> Result<(), Status> {
        let Some(inputs) = self.inputs(tx, id).await? else { return Ok(()) };
        let outcome = if inputs.lines.is_empty() {
            Outcome::Incomplete(Problem::new("server-vat-no-lines", &[]))
        } else {
            let rates = match self.known(tx, id).await? {
                Some((Some(digest), false)) if digest == inputs.digest()? => Rates::Trust,
                _ => Rates::Check,
            };
            self.compute(tx, &inputs, rates).await?
        };
        let problem = match outcome {
            Outcome::Complete(totals) if projection::stored(tx, self, id).await?.matches(Some(&totals)) => {
                // A writer still working from an older snapshot now fails instead of changing an issued document.
                sqlx::query("UPDATE vat_records SET digest = digest WHERE header = $1 AND record = $2")
                    .bind(self.family.header)
                    .bind(id)
                    .execute(&mut **tx)
                    .await
                    .map_err(internal)?;
                return Ok(());
            }
            Outcome::Complete(_) => Problem::new("server-vat-difference", &[]),
            Outcome::Incomplete(problem) | Outcome::Invalid(problem) => problem,
        };
        let name = self.name(tx, id).await?;
        Err(problem.status(Code::FailedPrecondition, name))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn inputs(amount: &str, category: &str) -> Inputs {
        Inputs {
            date: Some(jiff::civil::date(2025, 1, 1)),
            currency: Some("EUR".into()),
            lines: vec![Input { id: 1, amount: Some(amount.parse().unwrap()), rate: Some(Decimal::from(23)), category: Some(category.into()) }],
        }
    }

    #[test]
    fn a_digest_ignores_how_a_number_is_written_but_not_its_value() {
        let digest = |amount, category| inputs(amount, category).digest().unwrap();
        assert_eq!(digest("10", "S"), digest("10.00", "S"));
        assert_ne!(digest("10", "S"), digest("10.01", "S"));
        assert_ne!(digest("10", "S"), digest("10", "Z"));
        let mut other = inputs("10", "S");
        other.date = Some(jiff::civil::date(2025, 1, 2));
        assert_ne!(other.digest().unwrap(), digest("10", "S"));
    }
}
