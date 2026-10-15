//! The portable single-entry setup of a profile: its statement form,
//! income and expense categories, classes, the revaluation rules of those
//! classes and its settings, the counterpart of the double-entry accounting
//! blueprint. Items refer to each other by natural keys — a line by its
//! statement and form row, a category or class by its name — so the contract
//! carries no database ids. Only current items belong to the setup. Cash
//! accounts are the entity's own and stay out of it, with the rules that value
//! them. The setup names the accounting currency its books are kept in.

use std::collections::{BTreeMap, BTreeSet};

use common::proto::komp_ac::single_entry_accounting as api;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use sqlx::{PgConnection, Postgres, Transaction};
use tonic::Status;

use super::model::StoredChoice;
use super::{books, form, storage};
use crate::capabilities::contracts::{
    BlueprintAction, BlueprintActionKind, BlueprintApplyResult, BlueprintImportContext,
    BlueprintImportPhase, BlueprintOperation, BlueprintPlanContext, BlueprintSettings,
    BlueprintStep, ProfileBlueprint,
};
use crate::column_types::money::normalize_currency_code;

const FIELD: &str = super::ID;

/// Version 1 is the first contract; version 2 adds the accounting currency.
/// `decode` migrates older versions and keeps reading them.
const VERSION: u32 = 2;

pub(crate) struct SingleEntryBlueprint;

/// A domain choice written as its stored name, such as `income_and_expenses`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Choice<T>(T);

impl<T: StoredChoice> Serialize for Choice<T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.0.storage())
    }
}

impl<'de, T: StoredChoice> Deserialize<'de> for Choice<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = String::deserialize(deserializer)?;
        T::from_storage(&value)
            .map(Choice)
            .map_err(|_| serde::de::Error::custom(format!("unknown value '{value}'")))
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Contract {
    version: u32,
    /// The profile accounting currency, as an ISO 4217 code.
    accounting_currency: String,
    settings: SettingsContract,
    lines: Vec<LineContract>,
    categories: Vec<CategoryContract>,
    classes: Vec<ClassContract>,
    revaluation_rules: Vec<RuleContract>,
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct SettingsContract {
    allow_reopening: bool,
    /// The form row of the asset line money in transit feeds.
    transit_row: Option<i32>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct LineContract {
    statement: Choice<api::Statement>,
    form_row: i32,
    label: String,
    /// The section of a detail line; a total has none.
    section: Option<Choice<api::LineSection>>,
    parts: Vec<PartContract>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct PartContract {
    /// The form row of a line of the total's own statement.
    form_row: i32,
    subtract: bool,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct CategoryContract {
    name: String,
    kind: Choice<api::CategoryKind>,
    /// The form row of the income statement line the category feeds; none
    /// keeps it outside the tax base.
    line_row: Option<i32>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct ClassContract {
    name: String,
    book: Choice<api::ClassBook>,
    /// The form row of the statement of assets and liabilities line the
    /// class feeds.
    line_row: i32,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct RuleContract {
    class: String,
    mode: Choice<api::RevaluationMode>,
    reason: String,
    rate_policy: Option<Choice<api::RatePolicy>>,
    rate_source: String,
}

impl Contract {
    fn is_empty(&self) -> bool {
        self.settings == SettingsContract::default()
            && self.lines.is_empty()
            && self.categories.is_empty()
            && self.classes.is_empty()
            && self.revaluation_rules.is_empty()
    }

    /// The contract in a fixed order, so equal setups compare equal.
    fn normalized(mut self) -> Self {
        for line in &mut self.lines {
            line.parts.sort_by_key(|part| part.form_row);
        }
        self.lines
            .sort_by_key(|line| (line.statement, line.form_row));
        self.categories
            .sort_by(|left, right| left.name.cmp(&right.name));
        self.classes
            .sort_by(|left, right| left.name.cmp(&right.name));
        self.revaluation_rules
            .sort_by(|left, right| left.class.cmp(&right.class));
        self
    }

    fn line(&self, statement: api::Statement, row: i32) -> Option<&LineContract> {
        self.lines
            .iter()
            .find(|line| line.statement.0 == statement && line.form_row == row)
    }

    /// Checks that every reference resolves within the contract and returns
    /// the lines in an order where each total follows its parts. Field rules
    /// such as label length or revaluation modes are checked again by the
    /// saves that import the setup.
    fn order(&self) -> Result<Vec<usize>, Status> {
        let invalid = |detail: &str| {
            Status::invalid_argument(format!("Invalid single-entry setup: {detail}"))
        };
        let mut rows = BTreeSet::new();
        for line in &self.lines {
            if line.form_row <= 0 || !rows.insert((line.statement, line.form_row)) {
                return Err(invalid(
                    "each line has its own positive form row in its statement",
                ));
            }
            if line.label.trim().is_empty() {
                return Err(invalid("every line has a label"));
            }
            match line.section {
                Some(section) if form::section_statement(section.0) != Some(line.statement.0) => {
                    return Err(invalid("a detail line's section belongs to its statement"));
                }
                Some(_) if !line.parts.is_empty() => {
                    return Err(invalid("a detail line has no parts"));
                }
                None if line.parts.is_empty() => {
                    return Err(invalid("a total adds or subtracts at least one line"));
                }
                _ => {}
            }
            let mut parts = BTreeSet::new();
            for part in &line.parts {
                if part.form_row == line.form_row
                    || !parts.insert(part.form_row)
                    || self.line(line.statement.0, part.form_row).is_none()
                {
                    return Err(invalid(
                        "a total names other lines of its statement once each",
                    ));
                }
            }
        }
        let mut placed = BTreeSet::new();
        let mut order = Vec::with_capacity(self.lines.len());
        while order.len() < self.lines.len() {
            let ready: Vec<usize> = (0..self.lines.len())
                .filter(|index| !order.contains(index))
                .filter(|index| {
                    let line = &self.lines[*index];
                    line.parts
                        .iter()
                        .all(|part| placed.contains(&(line.statement, part.form_row)))
                })
                .collect();
            if ready.is_empty() {
                return Err(invalid(
                    "a total cannot include itself, also through other totals",
                ));
            }
            for index in ready {
                placed.insert((self.lines[index].statement, self.lines[index].form_row));
                order.push(index);
            }
        }
        let detail = |statement, row: i32, sections: &[api::LineSection]| {
            self.line(statement, row)
                .and_then(|line| line.section)
                .is_some_and(|section| sections.contains(&section.0))
        };
        let mut names = BTreeSet::new();
        for category in &self.categories {
            if !names.insert(category.name.as_str()) {
                return Err(invalid("category names are unique"));
            }
            let section = form::category_section(category.kind.0);
            if category
                .line_row
                .is_some_and(|row| !detail(api::Statement::IncomeAndExpenses, row, &[section]))
            {
                return Err(invalid("a category feeds a detail line of its own kind"));
            }
        }
        let mut classes = BTreeMap::new();
        for class in &self.classes {
            if classes.insert(class.name.as_str(), class.book.0).is_some() {
                return Err(invalid("class names are unique"));
            }
            if !detail(
                api::Statement::AssetsAndLiabilities,
                class.line_row,
                form::class_sections(class.book.0),
            ) {
                return Err(invalid(
                    "a class feeds an asset or liability detail line suitable for its book",
                ));
            }
        }
        if self.settings.transit_row.is_some_and(|row| {
            !detail(
                api::Statement::AssetsAndLiabilities,
                row,
                &[api::LineSection::Asset],
            )
        }) {
            return Err(invalid("money in transit feeds an asset detail line"));
        }
        let mut valued = BTreeSet::new();
        for rule in &self.revaluation_rules {
            match classes.get(rule.class.as_str()) {
                Some(api::ClassBook::Receivable | api::ClassBook::Payable) => {}
                _ => {
                    return Err(invalid(
                        "a revaluation rule values a receivable or payable class of the setup",
                    ));
                }
            }
            if !valued.insert(rule.class.as_str()) {
                return Err(invalid("a class has one revaluation rule"));
            }
        }
        Ok(order)
    }
}

fn decode(settings: &BlueprintSettings) -> Result<Contract, Status> {
    let value = settings
        .get(FIELD)
        .ok_or_else(|| Status::invalid_argument("The blueprint has no single-entry setup"))?;
    let version = value.get("version").cloned().unwrap_or_default();
    if !version
        .as_u64()
        .is_some_and(|version| (1..=u64::from(VERSION)).contains(&version))
    {
        return Err(Status::failed_precondition(format!(
            "Unsupported single-entry setup version {version}; this server reads versions 1 to {VERSION}"
        )));
    }
    let mut value = value.clone();
    // Version 1 books were always kept in EUR.
    if let Some(object) = value.as_object_mut().filter(|_| version == 1) {
        object
            .entry("accounting_currency")
            .or_insert_with(|| "EUR".into());
    }
    let mut contract: Contract = serde_json::from_value(value).map_err(|error| {
        Status::invalid_argument(format!("Invalid single-entry setup: {error}"))
    })?;
    contract.version = VERSION;
    contract.accounting_currency = normalize_currency_code(&contract.accounting_currency)?;
    contract.order()?;
    Ok(contract.normalized())
}

fn encode(contract: &Contract) -> Result<BlueprintSettings, Status> {
    let value = serde_json::to_value(contract).map_err(crate::error::internal)?;
    Ok(BlueprintSettings::from([(FIELD.into(), value)]))
}

fn stored<T: TryFrom<i32>>(value: i32) -> Result<Choice<T>, Status> {
    T::try_from(value)
        .map(Choice)
        .map_err(|_| Status::data_loss("Invalid stored single-entry choice"))
}

/// The current setup of a profile.
async fn export_contract(connection: &mut PgConnection, schema: i64) -> Result<Contract, Status> {
    let lines: Vec<api::FormLine> = storage::form_lines(&mut *connection, schema)
        .await?
        .into_iter()
        .filter(|line| !line.archived)
        .collect();
    let row = |id: &str| {
        lines
            .iter()
            .find(|line| line.id == id)
            .map(|line| line.form_row)
            .ok_or_else(|| {
                Status::data_loss(
                    "A current single-entry item refers to an archived statement form line",
                )
            })
    };
    let optional_row = |id: &str| {
        if id.is_empty() {
            Ok(None)
        } else {
            row(id).map(Some)
        }
    };
    let mut contract_lines = Vec::with_capacity(lines.len());
    for line in &lines {
        contract_lines.push(LineContract {
            statement: stored(line.statement)?,
            form_row: line.form_row,
            label: line.label.clone(),
            section: if line.section == 0 {
                None
            } else {
                Some(stored(line.section)?)
            },
            parts: line
                .parts
                .iter()
                .map(|part| {
                    Ok(PartContract {
                        form_row: row(&part.line_id)?,
                        subtract: part.subtract,
                    })
                })
                .collect::<Result<_, Status>>()?,
        });
    }
    let settings = books::settings(&mut *connection, schema).await?;
    let mut categories = Vec::new();
    for category in storage::categories(&mut *connection, schema)
        .await?
        .into_iter()
        .filter(|value| !value.archived)
    {
        categories.push(CategoryContract {
            kind: stored(category.kind)?,
            line_row: optional_row(&category.line_id)?,
            name: category.name,
        });
    }
    let current_classes: Vec<api::BookClass> = storage::book_classes(&mut *connection, schema)
        .await?
        .into_iter()
        .filter(|class| !class.archived)
        .collect();
    let mut classes = Vec::with_capacity(current_classes.len());
    for class in &current_classes {
        classes.push(ClassContract {
            name: class.name.clone(),
            book: stored(class.book)?,
            line_row: row(&class.line_id)?,
        });
    }
    let mut revaluation_rules = Vec::new();
    for rule in storage::revaluation_rules(&mut *connection, schema).await? {
        let Some(class) = current_classes
            .iter()
            .find(|class| !rule.class_id.is_empty() && class.id == rule.class_id)
        else {
            continue;
        };
        revaluation_rules.push(RuleContract {
            class: class.name.clone(),
            mode: stored(rule.mode)?,
            reason: rule.reason,
            rate_policy: if rule.rate_policy == 0 {
                None
            } else {
                Some(stored(rule.rate_policy)?)
            },
            rate_source: rule.rate_source,
        });
    }
    Ok(Contract {
        version: VERSION,
        accounting_currency: storage::accounting_currency(&mut *connection, schema).await?,
        settings: SettingsContract {
            allow_reopening: settings.allow_reopening,
            transit_row: optional_row(&settings.transit_line_id)?,
        },
        lines: contract_lines,
        categories,
        classes,
        revaluation_rules,
    }
    .normalized())
}

async fn configured(connection: &mut PgConnection, schema: i64) -> Result<bool, Status> {
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM single_entry_form_lines WHERE schema_id = $1)
             OR EXISTS (SELECT 1 FROM single_entry_categories WHERE schema_id = $1)
             OR EXISTS (SELECT 1 FROM single_entry_book_classes WHERE schema_id = $1)
             OR EXISTS (SELECT 1 FROM single_entry_revaluation_rules WHERE schema_id = $1)
             OR EXISTS (SELECT 1 FROM single_entry_settings_history WHERE schema_id = $1)",
    )
    .bind(schema)
    .fetch_one(connection)
    .await
    .map_err(crate::error::internal)
}

impl ProfileBlueprint for SingleEntryBlueprint {
    type ImportOperation = SingleEntryOperation;

    fn fields(&self) -> &'static [&'static str] {
        &[FIELD]
    }

    fn accounting_currency(
        &self,
        settings: &BlueprintSettings,
    ) -> Result<Option<&'static rusty_money::iso::Currency>, Status> {
        crate::column_types::money::require_iso_currency_code(
            &decode(settings)?.accounting_currency,
        )
        .map(Some)
        .map_err(Status::invalid_argument)
    }

    fn validate(&self, settings: &BlueprintSettings) -> Result<(), Status> {
        decode(settings).map(|_| ())
    }

    fn normalize(&self, settings: BlueprintSettings) -> Result<BlueprintSettings, Status> {
        encode(&decode(&settings)?)
    }

    async fn export(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        schema_id: i64,
        _table_ids: &[i64],
    ) -> Result<BlueprintSettings, Status> {
        encode(&export_contract(&mut **tx, schema_id).await?)
    }

    async fn plan(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: &BlueprintPlanContext<'_>,
        settings: &BlueprintSettings,
    ) -> Result<Vec<BlueprintStep<SingleEntryOperation>>, Status> {
        let contract = decode(settings)?;
        let mut steps = Vec::new();
        let target_currency = match context.target_schema_id {
            Some(schema) => sqlx::query_scalar::<_, Option<String>>(
                "SELECT accounting_currency FROM schemas WHERE id = $1",
            )
            .bind(schema)
            .fetch_one(&mut **tx)
            .await
            .map_err(crate::error::internal)?,
            None => None,
        };
        match target_currency {
            None => steps.push(BlueprintStep::Execute(SingleEntryOperation::SetCurrency(
                contract.accounting_currency.clone(),
            ))),
            Some(currency) if currency != contract.accounting_currency => {
                steps.push(BlueprintStep::Conflict {
                    resource: format!(
                        "profile/{}/accounting_currency",
                        context.target_profile_name
                    ),
                    detail: format!(
                        "the single-entry books are kept in {} and the profile in {currency}",
                        contract.accounting_currency,
                    ),
                });
                return Ok(steps);
            }
            Some(_) => {}
        }
        if contract.is_empty() {
            return Ok(steps);
        }
        let installed: bool =
            sqlx::query_scalar("SELECT to_regclass('single_entry_form_lines') IS NOT NULL")
                .fetch_one(&mut **tx)
                .await
                .map_err(crate::error::internal)?;
        if let Some(schema) = context.target_schema_id.filter(|_| installed) {
            if configured(&mut **tx, schema).await? {
                let resource =
                    format!("profile/{}/single-entry-setup", context.target_profile_name);
                steps.push(if export_contract(&mut **tx, schema).await? == contract {
                    BlueprintStep::Reuse { resource, detail: "the profile already has this single-entry setup".into() }
                } else {
                    BlueprintStep::Conflict {
                        resource,
                        detail: "the profile already has a different single-entry setup; import into a profile without one".into(),
                    }
                });
                return Ok(steps);
            }
        }
        steps.push(BlueprintStep::Execute(SingleEntryOperation::Import(
            contract,
        )));
        Ok(steps)
    }
}

#[derive(Serialize)]
pub(crate) enum SingleEntryOperation {
    /// Sets the accounting currency of a profile without one before the
    /// module is enabled, which requires it.
    SetCurrency(String),
    Import(Contract),
}

impl BlueprintOperation for SingleEntryOperation {
    fn phase(&self) -> BlueprintImportPhase {
        match self {
            Self::SetCurrency(_) => BlueprintImportPhase::BeforeTables,
            Self::Import(_) => BlueprintImportPhase::AfterTables,
        }
    }

    fn action(&self) -> BlueprintAction {
        let contract = match self {
            Self::SetCurrency(currency) => {
                return BlueprintAction {
                    action: BlueprintActionKind::Add,
                    resource: "profile/accounting_currency".into(),
                    detail: format!("keep the books in {currency}"),
                };
            }
            Self::Import(contract) => contract,
        };
        BlueprintAction {
            action: BlueprintActionKind::Add,
            resource: "profile/single-entry-setup".into(),
            detail: format!(
                "create {} statement form lines, {} categories, {} classes and {} revaluation rules",
                contract.lines.len(),
                contract.categories.len(),
                contract.classes.len(),
                contract.revaluation_rules.len(),
            ),
        }
    }

    async fn execute(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: &BlueprintImportContext<'_>,
    ) -> Result<BlueprintApplyResult, Status> {
        match self {
            // A currency set since planning is kept and must match.
            Self::SetCurrency(currency) => {
                let stored: Option<String> = sqlx::query_scalar(
                    "UPDATE schemas SET accounting_currency = COALESCE(accounting_currency, $2) WHERE id = $1 RETURNING accounting_currency",
                )
                .bind(context.target_schema_id)
                .bind(currency)
                .fetch_one(&mut **tx)
                .await
                .map_err(crate::error::internal)?;
                if stored.as_ref() != Some(currency) {
                    return Err(Status::failed_precondition(
                        "The profile accounting currency differs from the currency of the single-entry books",
                    ));
                }
            }
            Self::Import(contract) => import(tx, context, contract).await?,
        }
        Ok(BlueprintApplyResult::default())
    }
}

/// Creates the setup through the same saves as the API, so imported items
/// meet the rules of items entered by hand.
async fn import(
    tx: &mut Transaction<'_, Postgres>,
    context: &BlueprintImportContext<'_>,
    contract: &Contract,
) -> Result<(), Status> {
    let schema = context.target_schema_id;
    let (actor, profile) = (context.actor, context.target_profile_name);
    storage::lock(&mut **tx, schema).await?;
    let missing =
        || crate::error::internal("The single-entry setup refers to an item it did not create");
    let mut lines: BTreeMap<(api::Statement, i32), String> = BTreeMap::new();
    for index in contract.order()? {
        let line = &contract.lines[index];
        let statement = line.statement.0;
        let parts = line
            .parts
            .iter()
            .map(|part| {
                let line_id = lines
                    .get(&(statement, part.form_row))
                    .cloned()
                    .ok_or_else(missing)?;
                Ok(api::FormLinePart {
                    line_id,
                    subtract: part.subtract,
                })
            })
            .collect::<Result<_, Status>>()?;
        let saved = form::save_form_line(
            &mut **tx,
            schema,
            actor,
            api::SaveFormLineRequest {
                profile_name: profile.into(),
                line: Some(api::FormLine {
                    statement: statement as i32,
                    form_row: line.form_row,
                    label: line.label.clone(),
                    section: line.section.map_or(0, |section| section.0 as i32),
                    parts,
                    ..Default::default()
                }),
            },
        )
        .await?;
        lines.insert((statement, line.form_row), saved.id);
    }
    let line = |statement, row: Option<i32>| -> Result<String, Status> {
        row.map(|row| lines.get(&(statement, row)).cloned().ok_or_else(missing))
            .transpose()
            .map(Option::unwrap_or_default)
    };
    for category in &contract.categories {
        books::save_category(
            &mut **tx,
            schema,
            actor,
            api::SaveCategoryRequest {
                profile_name: profile.into(),
                category: Some(api::Category {
                    name: category.name.clone(),
                    kind: category.kind.0 as i32,
                    line_id: line(api::Statement::IncomeAndExpenses, category.line_row)?,
                    ..Default::default()
                }),
            },
        )
        .await?;
    }
    let mut classes = BTreeMap::new();
    for class in &contract.classes {
        let saved = books::save_book_class(
            &mut **tx,
            schema,
            actor,
            api::SaveBookClassRequest {
                profile_name: profile.into(),
                book_class: Some(api::BookClass {
                    name: class.name.clone(),
                    book: class.book.0 as i32,
                    line_id: line(api::Statement::AssetsAndLiabilities, Some(class.line_row))?,
                    ..Default::default()
                }),
            },
        )
        .await?;
        classes.insert(class.name.as_str(), saved.id);
    }
    let current = books::settings(&mut **tx, schema).await?;
    books::save_settings(
        &mut **tx,
        schema,
        actor,
        api::Settings {
            revision: current.revision,
            allow_reopening: contract.settings.allow_reopening,
            transit_line_id: line(
                api::Statement::AssetsAndLiabilities,
                contract.settings.transit_row,
            )?,
        },
    )
    .await?;
    for rule in &contract.revaluation_rules {
        let class_id = classes
            .get(rule.class.as_str())
            .cloned()
            .ok_or_else(missing)?;
        books::save_revaluation_rule(
            tx,
            schema,
            profile,
            actor,
            api::SaveRevaluationRuleRequest {
                profile_name: profile.into(),
                rule: Some(api::RevaluationRule {
                    class_id,
                    mode: rule.mode.0 as i32,
                    reason: rule.reason.clone(),
                    rate_policy: rule.rate_policy.map_or(0, |policy| policy.0 as i32),
                    rate_source: rule.rate_source.clone(),
                    ..Default::default()
                }),
            },
        )
        .await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A version 1 setup as it is written to blueprint files. It must stay
    /// readable by every later server.
    const VERSION_ONE: &str = r#"{
        "version": 1,
        "settings": { "allow_reopening": false, "transit_row": 3 },
        "lines": [
            { "statement": "income_and_expenses", "form_row": 1, "label": "Príjmy", "section": "income", "parts": [] },
            { "statement": "income_and_expenses", "form_row": 2, "label": "Výdavky", "section": "expense", "parts": [] },
            { "statement": "income_and_expenses", "form_row": 3, "label": "Rozdiel", "section": null,
              "parts": [{ "form_row": 1, "subtract": false }, { "form_row": 2, "subtract": true }] },
            { "statement": "assets_and_liabilities", "form_row": 1, "label": "Pohľadávky", "section": "asset", "parts": [] },
            { "statement": "assets_and_liabilities", "form_row": 2, "label": "Záväzky", "section": "liability", "parts": [] },
            { "statement": "assets_and_liabilities", "form_row": 3, "label": "Priebežné položky", "section": "asset", "parts": [] }
        ],
        "categories": [
            { "name": "Predaj tovaru", "kind": "income", "line_row": 1 },
            { "name": "Prijatý úver", "kind": "income", "line_row": null }
        ],
        "classes": [
            { "name": "Odberatelia", "book": "receivable", "line_row": 1 },
            { "name": "Dodávatelia", "book": "payable", "line_row": 2 }
        ],
        "revaluation_rules": [
            { "class": "Odberatelia", "mode": "automatic", "reason": "", "rate_policy": "published", "rate_source": "ecb" }
        ]
    }"#;

    fn settings(value: serde_json::Value) -> BlueprintSettings {
        BlueprintSettings::from([(FIELD.into(), value)])
    }

    fn version_one() -> serde_json::Value {
        serde_json::from_str(VERSION_ONE).unwrap()
    }

    fn rejected(change: impl FnOnce(&mut serde_json::Value)) -> bool {
        let mut value = version_one();
        change(&mut value);
        decode(&settings(value)).is_err()
    }

    #[test]
    fn version_one_setups_stay_readable_and_round_trip() {
        let contract = decode(&settings(version_one())).unwrap();
        assert_eq!(
            (contract.version, contract.accounting_currency.as_str()),
            (VERSION, "EUR")
        );
        assert_eq!(contract.lines.len(), 6);
        assert_eq!(
            contract.revaluation_rules[0].rate_policy,
            Some(Choice(api::RatePolicy::Published))
        );
        let encoded = encode(&contract).unwrap();
        assert_eq!(decode(&encoded).unwrap(), contract);
        assert_eq!(
            SingleEntryBlueprint
                .normalize(settings(version_one()))
                .unwrap(),
            encoded
        );
    }

    #[test]
    fn equal_setups_compare_equal_in_any_order() {
        let mut shuffled = version_one();
        shuffled["lines"].as_array_mut().unwrap().reverse();
        shuffled["categories"].as_array_mut().unwrap().reverse();
        shuffled["lines"][3]["parts"]
            .as_array_mut()
            .unwrap()
            .reverse();
        assert_eq!(
            decode(&settings(shuffled)).unwrap(),
            decode(&settings(version_one())).unwrap()
        );
    }

    #[test]
    fn totals_are_created_after_their_parts() {
        let contract = decode(&settings(version_one())).unwrap();
        let order = contract.order().unwrap();
        let position = |row| {
            order
                .iter()
                .position(|index| {
                    let line = &contract.lines[*index];
                    line.statement.0 == api::Statement::IncomeAndExpenses && line.form_row == row
                })
                .unwrap()
        };
        assert!(position(3) > position(1) && position(3) > position(2));
    }

    #[test]
    fn the_standard_form_is_a_valid_setup() {
        let lines = form::standard_form();
        let row = |id: &str| lines.iter().find(|line| line.id == id).unwrap().form_row;
        let contract = Contract {
            version: VERSION,
            accounting_currency: "EUR".into(),
            settings: SettingsContract::default(),
            lines: lines
                .iter()
                .map(|line| LineContract {
                    statement: stored(line.statement).unwrap(),
                    form_row: line.form_row,
                    label: line.label.clone(),
                    section: if line.section == 0 {
                        None
                    } else {
                        Some(stored(line.section).unwrap())
                    },
                    parts: line
                        .parts
                        .iter()
                        .map(|part| PartContract {
                            form_row: row(&part.line_id),
                            subtract: part.subtract,
                        })
                        .collect(),
                })
                .collect(),
            categories: Vec::new(),
            classes: Vec::new(),
            revaluation_rules: Vec::new(),
        };
        assert_eq!(contract.order().unwrap().len(), 33);
        assert_eq!(
            decode(&encode(&contract).unwrap()).unwrap(),
            contract.normalized()
        );
    }

    #[test]
    fn invalid_setups_are_rejected_before_import() {
        assert!(rejected(|value| value["version"] = 3.into()));
        assert!(rejected(|value| value["version"] = 0.into()));
        assert!(rejected(|value| value["extra"] = true.into()));
        assert!(rejected(
            |value| value["lines"][0]["statement"] = "unspecified".into()
        ));
        assert!(rejected(
            |value| value["lines"][0]["section"] = "asset".into()
        ));
        assert!(rejected(|value| value["lines"][1]["form_row"] = 1.into()));
        assert!(rejected(|value| value["lines"][0]["label"] = " ".into()));
        assert!(rejected(
            |value| value["lines"][2]["parts"] = serde_json::json!([])
        ));
        assert!(rejected(
            |value| value["lines"][2]["parts"][0]["form_row"] = 3.into()
        ));
        assert!(rejected(
            |value| value["lines"][2]["parts"][1]["form_row"] = 1.into()
        ));
        assert!(rejected(
            |value| value["lines"][2]["parts"][0]["form_row"] = 9.into()
        ));
        assert!(rejected(|value| value["lines"][0]["parts"] =
            serde_json::json!([{ "form_row": 2, "subtract": false }])));
        assert!(rejected(
            |value| value["categories"][0]["line_row"] = 2.into()
        ));
        assert!(rejected(
            |value| value["categories"][1]["name"] = "Predaj tovaru".into()
        ));
        assert!(rejected(|value| value["classes"][0]["line_row"] = 2.into()));
        assert!(rejected(
            |value| value["classes"][0]["book"] = "register".into()
        ));
        assert!(rejected(|value| value["settings"]["transit_row"] = 2.into()));
        assert!(rejected(
            |value| value["revaluation_rules"][0]["class"] = "Nikto".into()
        ));
        assert!(rejected(|value| {
            let rule = value["revaluation_rules"][0].clone();
            value["revaluation_rules"]
                .as_array_mut()
                .unwrap()
                .push(rule);
        }));
    }

    #[test]
    fn version_two_names_a_valid_accounting_currency() {
        let current = |currency: Option<&str>| {
            let mut value = version_one();
            value["version"] = 2.into();
            if let Some(currency) = currency {
                value["accounting_currency"] = currency.into();
            }
            decode(&settings(value))
        };
        assert_eq!(current(Some("CZK")).unwrap().accounting_currency, "CZK");
        assert!(current(None).is_err(), "only version 1 implies EUR");
        assert!(current(Some("XYZ")).is_err());
        let mut explicit = version_one();
        explicit["accounting_currency"] = "USD".into();
        assert_eq!(
            decode(&settings(explicit)).unwrap().accounting_currency,
            "USD"
        );
    }

    #[test]
    fn the_setup_currency_is_the_planned_accounting_currency() {
        let mut value = version_one();
        value["version"] = 2.into();
        value["accounting_currency"] = "CZK".into();
        assert_eq!(
            SingleEntryBlueprint
                .accounting_currency(&settings(value))
                .unwrap(),
            Some(rusty_money::iso::CZK)
        );
        assert_eq!(
            SingleEntryBlueprint
                .accounting_currency(&settings(version_one()))
                .unwrap(),
            Some(rusty_money::iso::EUR),
            "version 1 books were kept in EUR",
        );
    }

    #[test]
    fn circular_totals_are_rejected() {
        assert!(rejected(|value| {
            value["lines"].as_array_mut().unwrap().push(serde_json::json!({
                "statement": "income_and_expenses", "form_row": 4, "label": "Kruh", "section": null,
                "parts": [{ "form_row": 5, "subtract": false }]
            }));
            value["lines"].as_array_mut().unwrap().push(serde_json::json!({
                "statement": "income_and_expenses", "form_row": 5, "label": "Kruh", "section": null,
                "parts": [{ "form_row": 4, "subtract": false }]
            }));
        }));
    }

    #[test]
    fn an_empty_setup_imports_nothing() {
        let empty = Contract {
            version: VERSION,
            accounting_currency: "EUR".into(),
            settings: SettingsContract::default(),
            lines: Vec::new(),
            categories: Vec::new(),
            classes: Vec::new(),
            revaluation_rules: Vec::new(),
        };
        assert!(empty.is_empty());
        assert!(!decode(&settings(version_one())).unwrap().is_empty());
    }
}
