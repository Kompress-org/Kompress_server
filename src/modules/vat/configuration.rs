use super::*;
use crate::catalog::shared::{
    column_mapping::{TableColumnMapping, load_table_column_mappings_by_table},
    table_resolution::resolve_visible_table,
    table_source::quote,
};
use crate::table_definition::{
    models::{ColumnDeclaration as Column, TableDefinitionRequest},
    operations::{
        add_table_columns::{execute_add_columns, prepare_typed_add_columns},
        post_table_definition::{execute_table_definition, prepare_table_definition},
    },
};
use Role::*;
use calculate::{Adopted, Calculator, Problem};
use common::{
    alias::{canonical_alias, canonical_table_name}, iso_money::require_iso_currency_code, row_currency::RowCurrency,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct Spec {
    pub header: String,
    pub lines: String,
    #[serde(default)]
    pub summary: String,
    #[serde(default)]
    pub rates: String,
    #[serde(default)]
    pub fixed_currency: String,
    pub columns: BTreeMap<Role, String>,
}
impl TryFrom<api::Document> for Spec {
    type Error = Status;
    fn try_from(value: api::Document) -> Result<Self, Status> {
        let mut columns = BTreeMap::new();
        for field in value.columns {
            let role = Role::try_from(field.role).ok().filter(|role| *role != Unspecified)
                .ok_or_else(|| unknown_setting(field.role))?;
            if field.name.is_empty() {
                return Err(needs_column(role));
            }
            if columns.insert(role, field.name).is_some() {
                return Err(unknown_setting(format!("{role:?}")));
            }
        }
        Ok(Self {
            header: value.header,
            lines: value.lines,
            summary: value.summary,
            rates: value.rates,
            fixed_currency: value.fixed_currency,
            columns,
        })
    }
}
impl From<Spec> for api::Document {
    fn from(value: Spec) -> Self {
        Self {
            header: value.header,
            lines: value.lines,
            summary: value.summary,
            rates: value.rates,
            fixed_currency: value.fixed_currency,
            columns: value
                .columns
                .into_iter()
                .map(|(role, name)| api::Binding {
                    role: role as i32,
                    name,
                })
                .collect(),
        }
    }
}

pub(super) fn unknown_setting(detail: impl std::fmt::Display) -> Status {
    crate::i18n::status_args(Code::InvalidArgument, "server-vat-unknown-setting", &[("detail", detail.to_string())])
}
pub(super) fn needs_column(role: Role) -> Status {
    crate::i18n::status_args(Code::InvalidArgument, "server-vat-needs-column", &[("field", format!("{role:?}"))])
}
pub(super) fn table_error(key: &'static str, table: &str) -> Status {
    crate::i18n::status_args(Code::InvalidArgument, key, &[("table", table.into())])
}

/// The bindings nothing can be calculated without. Others are optional or created.
const CHOSEN: [Role; 3] = [Date, Owner, Amount];

impl Spec {
    /// What can be said about the choice before any table is read.
    pub fn check(&self) -> Result<(), Status> {
        if self.header.is_empty() || self.lines.is_empty() || canonical_table_name(&self.header) == canonical_table_name(&self.lines) {
            return Err(invalid());
        }
        if let Some(role) = CHOSEN.iter().find(|role| !self.columns.contains_key(role)) {
            return Err(needs_column(*role));
        }
        if self.fixed_currency.is_empty() != self.columns.contains_key(&Currency) {
            return Err(crate::i18n::status(Code::InvalidArgument, "server-vat-currency-source"));
        }
        if !self.fixed_currency.is_empty() && require_iso_currency_code(&self.fixed_currency).is_err() {
            return Err(crate::i18n::status_args(
                Code::InvalidArgument,
                "server-vat-fixed-currency",
                &[("currency", self.fixed_currency.clone())],
            ));
        }
        Ok(())
    }

    /// The rates table, or the one that is created.
    pub fn rates_table(&self) -> &str {
        if self.rates.is_empty() { "sadzby_dph" } else { &self.rates }
    }

    /// Whether `installed` is this choice. What it left out was chosen by the server.
    pub fn describes(&self, installed: &Self) -> bool {
        let table = |stated: &str, found: &str| stated.is_empty() || canonical_table_name(stated) == canonical_table_name(found);
        table(&self.header, &installed.header)
            && table(&self.lines, &installed.lines)
            && table(&self.summary, &installed.summary)
            && table(&self.rates, &installed.rates)
            && self.fixed_currency == installed.fixed_currency
            && self.columns.contains_key(&DateFallback) == installed.columns.contains_key(&DateFallback)
            && self.columns.iter().all(|(role, name)| {
                installed.columns.get(role).is_some_and(|found| canonical_alias(found) == canonical_alias(name))
            })
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Part {
    Header,
    Lines,
    Summary,
    Rates,
}
pub(super) fn part(role: Role) -> Part {
    match role {
        Owner | Amount | Rate | Category => Part::Lines,
        SummaryOwner | SummaryCategory | SummaryRate | Base | Vat | Reason | ReasonCode => Part::Summary,
        RateName | RateValue | RateCategory | ValidFrom | ValidTo | Exemption | ExemptionCode => Part::Rates,
        _ => Part::Header,
    }
}

/// Values the server writes.
pub(super) fn is_output(role: Role) -> bool {
    part(role) == Part::Summary || TOTALS.contains(&role)
}

/// Whether a column of this type can hold the value at all. A link also needs the right
/// target, and an amount the right currency.
pub(super) fn fits(role: Role, ty: &FieldType) -> bool {
    match role {
        Date | DateFallback | ValidFrom | ValidTo => *ty == FieldType::Date,
        Currency => matches!(ty, FieldType::Currency | FieldType::Text),
        Owner | SummaryOwner => ty.link_target().is_some(),
        Rate | SummaryRate | RateValue => *ty == FieldType::Numeric,
        Category | SummaryCategory | Reason | ReasonCode | RateName | RateCategory | Exemption | ExemptionCode => {
            *ty == FieldType::Text
        }
        Amount | Net | Tax | Gross | LineTotal | Payable | Base | Vat => matches!(ty, FieldType::Numeric | FieldType::Money),
        Unspecified => false,
    }
}

#[derive(Clone, sqlx::FromRow)]
pub(super) struct Family {
    pub header: i64,
    pub lines: i64,
    pub summary: i64,
    pub rates: i64,
    pub fixed_currency: Option<String>,
}
impl Family {
    pub fn tables(&self) -> [i64; 4] {
        [self.header, self.lines, self.summary, self.rates]
    }
    fn table(&self, role: Role) -> i64 {
        match part(role) {
            Part::Header => self.header,
            Part::Lines => self.lines,
            Part::Summary => self.summary,
            Part::Rates => self.rates,
        }
    }
    pub async fn fields(&self, tx: Tx<'_, '_>) -> Result<Fields, Status> {
        let mut fields = Fields::default();
        let bindings: Vec<(i32, String, String)> = sqlx::query_as(
            "SELECT v.role, c.physical_name, c.display_name FROM vat_columns v
             JOIN table_definition_columns c ON c.id = v.column_id WHERE v.header = $1",
        )
        .bind(self.header)
        .fetch_all(&mut **tx)
        .await
        .map_err(internal)?;
        for (role, name, display) in bindings {
            let role = Role::try_from(role).map_err(internal)?;
            fields.physical.insert(role, name);
            fields.display.insert(role, display);
        }
        Ok(fields)
    }
    pub async fn spec(&self, tx: Tx<'_, '_>) -> Result<Spec, Status> {
        let (header, lines, summary, rates) = sqlx::query_as(
            "SELECT h.table_name, l.table_name, s.table_name, r.table_name
             FROM vat_documents d JOIN table_definitions h ON h.id = d.header
             JOIN table_definitions l ON l.id = d.lines
             JOIN table_definitions s ON s.id = d.summary
             JOIN table_definitions r ON r.id = d.rates WHERE d.header = $1",
        )
        .bind(self.header)
        .fetch_one(&mut **tx)
        .await
        .map_err(internal)?;
        Ok(Spec {
            header,
            lines,
            summary,
            rates,
            fixed_currency: self.fixed_currency.clone().unwrap_or_default(),
            columns: self.fields(tx).await?.display,
        })
    }
}

#[derive(Default)]
pub(super) struct Fields {
    pub physical: BTreeMap<Role, String>,
    pub display: BTreeMap<Role, String>,
}
impl Fields {
    pub fn sql(&self, role: Role) -> String {
        quote(&self.physical[&role])
    }
}

const FAMILY: &str = "SELECT header, lines, summary, rates, fixed_currency FROM vat_documents";

pub(super) async fn all(tx: Tx<'_, '_>, schema: i64) -> Result<Vec<Family>, Status> {
    sqlx::query_as(sqlx::AssertSqlSafe(format!("{FAMILY} WHERE schema_id = $1 ORDER BY header")))
        .bind(schema).fetch_all(&mut **tx).await.map_err(internal)
}

pub(super) async fn find(tx: Tx<'_, '_>, header: i64) -> Result<Option<Family>, Status> {
    sqlx::query_as(sqlx::AssertSqlSafe(format!("{FAMILY} WHERE header = $1")))
        .bind(header).fetch_optional(&mut **tx).await.map_err(internal)
}

pub(super) async fn everywhere(tx: Tx<'_, '_>) -> Result<Vec<Family>, Status> {
    // Without the module there is nothing to read, not even its tables.
    let used: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM profile_modules WHERE module_id = $1)")
        .bind(ID).fetch_one(&mut **tx).await.map_err(internal)?;
    if !used {
        return Ok(vec![]);
    }
    sqlx::query_as(sqlx::AssertSqlSafe(format!("{FAMILY} ORDER BY header")))
        .fetch_all(&mut **tx).await.map_err(internal)
}

/// Outputs that are sometimes empty, such as a total before the document has a date.
pub(super) const CAN_BE_EMPTY: [Role; 8] = [Net, Tax, Gross, LineTotal, Payable, SummaryRate, Reason, ReasonCode];

pub(super) fn mismatch(key: &'static str, table: &str, column: &str, expected: &str) -> Status {
    crate::i18n::status_args(
        Code::InvalidArgument,
        key,
        &[
            ("table", table.into()),
            ("column", column.into()),
            ("expected", expected.into()),
        ],
    )
}

pub(super) fn expected_type(role: Role, spec: &Spec) -> String {
    match role {
        Date | DateFallback | ValidFrom | ValidTo => "date".into(),
        Currency => "currency / text".into(),
        Owner | SummaryOwner => format!("link({})", spec.header),
        Rate | SummaryRate | RateValue => "numeric".into(),
        Category | SummaryCategory | Reason | ReasonCode | RateName | RateCategory | Exemption
        | ExemptionCode => "text".into(),
        Amount | Net | Tax | Gross | LineTotal | Payable | Base | Vat => {
            let code = spec.columns.get(&Currency).unwrap_or(&spec.fixed_currency);
            format!("numeric / money ({code})")
        }
        Unspecified => String::new(),
    }
}

fn compatible_amount(
    c: &TableColumnMapping,
    role: Role,
    f: &Family,
    columns: &BTreeMap<Role, &TableColumnMapping>,
) -> bool {
    if c.field_type == FieldType::Numeric {
        return true;
    }
    if c.field_type != FieldType::Money {
        return false;
    }
    match (&f.fixed_currency, &c.row_currency) {
        (Some(code), RowCurrency::None) => c.currency.as_ref() == Some(code),
        (None, RowCurrency::Amount { currency_column }) if f.table(role) == f.header => {
            currency_column == &columns[&Currency].physical_name
        }
        (None, RowCurrency::SourceAmount { source, .. }) if f.table(role) != f.header => {
            let link = if role == Amount { Owner } else { SummaryOwner };
            source.link_column == columns[&link].physical_name
                && source.source_column == columns[&Currency].physical_name
        }
        _ => false,
    }
}

async fn resolve(tx: Tx<'_, '_>, f: &Family, s: &Spec) -> Result<Vec<(Role, i64)>, Status> {
    let tables = f.tables();
    let mappings = load_table_column_mappings_by_table(&mut **tx, &tables)
        .await
        .map_err(internal)?;
    let names = BTreeMap::from([
        (f.header, &s.header),
        (f.lines, &s.lines),
        (f.summary, &s.summary),
        (f.rates, &s.rates),
    ]);
    let mut ids = BTreeSet::new();
    let mut fields = BTreeMap::new();
    for (&role, name) in &s.columns {
        let table = f.table(role);
        let c = mappings
            .get(&table)
            .and_then(|list| {
                list.iter()
                    .find(|c| canonical_alias(&c.display_name) == canonical_alias(name))
            })
            .ok_or_else(|| {
                mismatch(
                    "server-vat-missing-column",
                    names[&table],
                    name,
                    &expected_type(role, s),
                )
            })?;
        if !ids.insert(c.id) {
            return Err(mismatch(
                "server-vat-duplicate-column",
                names[&table],
                name,
                "",
            ));
        }
        fields.insert(role, c);
    }
    for role in [
        Date,
        Owner,
        Amount,
        Rate,
        Category,
        Net,
        Tax,
        Gross,
        SummaryOwner,
        SummaryCategory,
        SummaryRate,
        Base,
        Vat,
        RateName,
        RateValue,
        RateCategory,
        ValidFrom,
        ValidTo,
        Exemption,
        ExemptionCode,
    ] {
        if !fields.contains_key(&role) {
            return Err(needs_column(role));
        }
    }
    if fields.contains_key(&Currency) == f.fixed_currency.is_some() {
        return Err(crate::i18n::status(Code::InvalidArgument, "server-vat-currency-source"));
    }
    let links: Vec<i64> = sqlx::query_scalar(
        "SELECT column_id FROM table_definition_links WHERE linked_table_id = $1 AND source_table_id = ANY($2)",
    )
    .bind(f.header)
    .bind(&tables[..])
    .fetch_all(&mut **tx)
    .await
    .map_err(internal)?;
    for role in [Owner, SummaryOwner] {
        let table = f.table(role);
        if let Some((parent, link)) = crate::tables_data::row_locks::owner_link(tx, table).await?
            && (parent != f.header || fields[&role].physical_name != link)
        {
            return Err(mismatch(
                "server-vat-owner-column",
                names[&table],
                &fields[&role].display_name,
                &s.header,
            ));
        }
    }
    let computed: Vec<i64> = sqlx::query_scalar(
        "SELECT c.id FROM table_definition_columns c WHERE c.table_definition_id = ANY($1)
         AND (EXISTS (SELECT 1 FROM table_scripts WHERE table_definitions_id = c.table_definition_id AND target_column = c.physical_name)
           OR EXISTS (SELECT 1 FROM table_definition_link_projections WHERE output_column_id = c.id))")
        .bind(&tables[..])
        .fetch_all(&mut **tx)
        .await
        .map_err(internal)?;
    let definitions: Vec<(i64, serde_json::Value)> =
        sqlx::query_as("SELECT id, columns FROM table_definitions WHERE id = ANY($1)")
            .bind(&tables[..])
            .fetch_all(&mut **tx)
            .await
            .map_err(internal)?;
    let mut required = BTreeSet::new();
    for (table, columns) in definitions {
        let columns = crate::table_script::validation::read_columns(columns)?;
        required.extend(columns.into_iter().filter(|c| c.required).map(|c| (table, c.name)));
    }
    for (&role, &c) in &fields {
        let valid = match role {
            Owner | SummaryOwner => links.contains(&c.id),
            Amount | Net | Tax | Gross | LineTotal | Payable | Base | Vat => {
                compatible_amount(c, role, f, &fields)
            }
            _ => fits(role, &c.field_type),
        };
        let output = is_output(role) || role == Owner;
        let table = names[&f.table(role)];
        if !valid {
            return Err(mismatch(
                "server-vat-column",
                table,
                &c.display_name,
                &expected_type(role, s),
            ));
        }
        if CAN_BE_EMPTY.contains(&role) && required.contains(&(f.table(role), c.display_name.clone())) {
            return Err(mismatch("server-vat-required-column", table, &c.display_name, ""));
        }
        if output && (!c.accepts_record_input() || computed.contains(&c.id)) {
            return Err(mismatch(
                "server-vat-computed-column",
                table,
                &c.display_name,
                "",
            ));
        }
    }
    Ok(fields.into_iter().map(|(role, c)| (role, c.id)).collect())
}

pub(super) async fn validate(tx: Tx<'_, '_>, f: &Family) -> Result<(), Status> {
    let s = f.spec(tx).await?;
    resolve(tx, f, &s).await.map(|_| ())
}

async fn local(tx: Tx<'_, '_>, profile: &str, name: &str) -> Result<i64, Status> {
    let t = resolve_visible_table(&mut **tx, profile, name).await?;
    if t.is_global {
        return Err(table_error("server-vat-other-table", name));
    }
    let id = sqlx::query_scalar(
        "SELECT id FROM table_definitions t WHERE id = $1 AND table_kind = 'dynamic' AND NOT deleted
           AND NOT EXISTS (SELECT 1 FROM table_storage_bindings WHERE table_definition_id = t.id) FOR UPDATE")
        .bind(t.table_definition_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(internal)?;
    id.ok_or_else(|| table_error("server-vat-other-table", name))
}

/// A name for a new column that no column of the table has yet.
fn free(taken: &mut BTreeSet<String>, name: &str) -> String {
    let numbered = (2..).map(|n| format!("{name} {n}"));
    let found = std::iter::once(name.to_owned()).chain(numbered).find(|name| taken.insert(canonical_alias(name)));
    found.expect("an endless series has a free name")
}

async fn taken_columns(tx: Tx<'_, '_>, table: i64) -> Result<BTreeSet<String>, Status> {
    let columns = load_table_column_mappings_by_table(&mut **tx, &[table]).await.map_err(internal)?;
    Ok(columns.values().flatten().map(|c| canonical_alias(&c.display_name)).collect())
}

/// The summary table to create for a document type, under a name no table has or is about to get.
pub(super) async fn free_summary(
    tx: Tx<'_, '_>,
    profile: &str,
    header: &str,
    planned: &BTreeSet<String>,
) -> Result<String, Status> {
    for n in 1.. {
        let name = if n == 1 { format!("{header}_vat") } else { format!("{header}_vat_{n}") };
        if planned.contains(&canonical_table_name(&name)) {
            continue;
        }
        if crate::catalog::repo::tables::find_visible(&mut **tx, profile, &name).await.map_err(internal)?.is_none() {
            return Ok(name);
        }
    }
    unreachable!("an endless series has a free name")
}

/// The columns of the rates table, under the chosen names or the usual ones.
fn rate_columns(s: &mut Spec) -> Vec<Column> {
    let named = rates::declarations().into_iter().map(|(role, mut def)| {
        def.name = s.columns.entry(role).or_insert_with(|| def.name.clone()).clone();
        def
    });
    named.collect()
}

/// Refuses an existing table that is not a rates table, and returns the columns to add to it.
pub(super) async fn missing_rate_columns(tx: Tx<'_, '_>, profile: &str, s: &mut Spec) -> Result<Vec<Column>, Status> {
    let table = local(tx, profile, s.rates_table()).await?;
    let columns = load_table_column_mappings_by_table(&mut **tx, &[table]).await.map_err(internal)?;
    let wanted = rate_columns(s);
    let mut missing = Vec::new();
    for ((role, _), def) in rates::declarations().into_iter().zip(wanted) {
        let found = columns.values().flatten().find(|c| canonical_alias(&c.display_name) == canonical_alias(&def.name));
        let error = match found {
            Some(column) if fits(role, &column.field_type) => continue,
            Some(_) => "server-vat-column",
            None if matches!(role, Exemption | ExemptionCode) => {
                missing.push(def);
                continue;
            }
            None => "server-vat-missing-column",
        };
        return Err(mismatch(error, s.rates_table(), &def.name, &expected_type(role, s)));
    }
    Ok(missing)
}

async fn define(
    tx: Tx<'_, '_>,
    profile: &str,
    name: &str,
    columns: Vec<Column>,
    create: bool,
) -> Result<(), Status> {
    if columns.is_empty() {
        return Ok(());
    }
    let request = TableDefinitionRequest {
        row_display_columns: if create {
            columns
                .iter()
                .find(|c| c.field_type == FieldType::Text)
                .map(|c| c.name.clone())
                .into_iter()
                .collect()
        } else {
            Vec::new()
        },
        profile_name: profile.into(),
        table_name: name.into(),
        columns,
        ..Default::default()
    };
    if create {
        let modules = crate::capabilities::for_profile_on(tx, profile).await?;
        crate::capabilities::registry().validate_public_definition(&request)?;
        execute_table_definition(tx, prepare_table_definition(request, &modules)?).await?;
    } else {
        execute_add_columns(tx, prepare_typed_add_columns(request)?).await?;
    }
    Ok(())
}

/// Offers the codes a person can choose from. Any other code is refused by the calculation too.
async fn offer_categories(tx: Tx<'_, '_>, table: i64, name: &str) -> Result<(), Status> {
    use common::proto::kompress::table_validation::{AllowedValues, FieldValidation};
    let columns = load_table_column_mappings_by_table(&mut **tx, &[table]).await.map_err(internal)?;
    let Some(column) = columns.values().flatten().find(|c| canonical_alias(&c.display_name) == canonical_alias(name)) else {
        return Ok(());
    };
    use vat_calculation::VatCategory::*;
    let values = [Standard, ReverseCharge, OutsideScope, Exempt, Zero, IntraCommunity, Export];
    let validation = FieldValidation {
        allowed_values: Some(AllowedValues {
            values: values.iter().map(|category| category.code().into()).collect(),
            allow_empty: true,
            case_insensitive: false,
        }),
        ..Default::default()
    };
    crate::table_validation::repo::store_field_validation(
        tx,
        table,
        &column.physical_name,
        validation,
        crate::table_validation::repo::RequiredSettingSource::Unchanged,
        None,
    )
    .await
    .map(|_| ())
}

/// Existing documents counted, and the first few named.
#[derive(Default)]
pub(super) struct Affected {
    pub count: i64,
    pub documents: Vec<(String, Option<Problem>)>,
}
impl Affected {
    async fn add(&mut self, tx: Tx<'_, '_>, document: &Calculator, id: i64, problem: Option<Problem>) -> Result<(), Status> {
        const NAMED: usize = 5;
        self.count += 1;
        if self.documents.len() < NAMED {
            self.documents.push((document.name(tx, id).await?, problem));
        }
        Ok(())
    }
}

/// What switching VAT on did to the documents that already existed.
#[derive(Default)]
pub(super) struct Adoption {
    /// Stored totals or summary rows were replaced or cleared.
    pub replaced: Affected,
    pub uncalculable: Affected,
    pub locked: i64,
}
impl Adoption {
    /// For callers that cannot ask whether existing values may be replaced.
    pub fn refuse_loss(&self) -> Result<(), Status> {
        if self.replaced.count == 0 {
            return Ok(());
        }
        let names = self.replaced.documents.iter().map(|(name, _)| name.as_str()).collect::<Vec<_>>().join(", ");
        Err(crate::i18n::status_args(
            Code::FailedPrecondition,
            "server-vat-overwrite",
            &[("count", self.replaced.count.to_string()), ("documents", names)],
        ))
    }
}

async fn adopt(tx: Tx<'_, '_>, family: &Family, actor: Option<uuid::Uuid>) -> Result<Adoption, Status> {
    let document = Calculator::load(tx, family.clone()).await?;
    let ids: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT id FROM {} WHERE NOT deleted ORDER BY id",
        document.header.physical_relation()
    )))
    .fetch_all(&mut **tx)
    .await
    .map_err(internal)?;
    let mut result = Adoption::default();
    for id in ids {
        match document.adopt(tx, id, actor).await? {
            Adopted::Unchanged => {}
            Adopted::Locked => result.locked += 1,
            Adopted::Replaced => result.replaced.add(tx, &document, id, None).await?,
            Adopted::Uncalculable { problem, clears } => {
                if clears {
                    result.replaced.add(tx, &document, id, None).await?;
                }
                result.uncalculable.add(tx, &document, id, Some(problem)).await?;
            }
        }
    }
    Ok(result)
}

pub(super) async fn enable(
    tx: Tx<'_, '_>,
    schema: i64,
    profile: &str,
    mut s: Spec,
    seed_created_rates: bool,
    actor: Option<uuid::Uuid>,
) -> Result<Adoption, Status> {
    s.check()?;
    let header = local(tx, profile, &s.header).await?;
    let lines = local(tx, profile, &s.lines).await?;
    let existing = all(tx, schema).await?;
    if existing.iter().any(|f| f.header == header) {
        return Err(table_error("server-vat-already", &s.header));
    }
    let fixed_currency = (!s.fixed_currency.is_empty()).then(|| s.fixed_currency.clone());
    let amount = |name: &str| match &fixed_currency {
        Some(code) => Column {
            currency: code.clone(),
            ..Column::new(name, FieldType::Money)
        },
        None => Column::new(name, FieldType::Numeric),
    };
    let mut added = Vec::new();
    let mut taken = taken_columns(tx, header).await?;
    for (role, name) in [(Net, "Net"), (Tax, "VAT"), (Gross, "Gross")] {
        if let std::collections::btree_map::Entry::Vacant(slot) = s.columns.entry(role) {
            let name = slot.insert(free(&mut taken, name));
            added.push(amount(name));
        }
    }
    define(tx, profile, &s.header, added, false).await?;
    let mut added = Vec::new();
    let mut taken = taken_columns(tx, lines).await?;
    for (role, name, ty) in [(Rate, "VAT rate", FieldType::Numeric), (Category, "VAT category", FieldType::Text)] {
        if let std::collections::btree_map::Entry::Vacant(slot) = s.columns.entry(role) {
            let name = slot.insert(free(&mut taken, name));
            added.push(Column::new(name.clone(), ty));
        }
    }
    let new_category = added.iter().any(|c| c.field_type == FieldType::Text);
    define(tx, profile, &s.lines, added, false).await?;
    if new_category {
        offer_categories(tx, lines, &s.columns[&Category]).await?;
    }
    let create = s.summary.is_empty();
    if create {
        s.summary = free_summary(tx, profile, &s.header, &BTreeSet::new()).await?;
    }
    let mut additions = Vec::new();
    for (role, def) in [
        (
            SummaryOwner,
            Column {
                required: true,
                ..Column::new("Document", FieldType::Link(s.header.clone()))
            },
        ),
        (SummaryCategory, Column::new("Category", FieldType::Text)),
        (SummaryRate, Column::new("Rate", FieldType::Numeric)),
        (Base, amount("Base")),
        (Vat, amount("VAT")),
        (Reason, Column::new("Exemption reason", FieldType::Text)),
        (
            ReasonCode,
            Column::new("Exemption reason code", FieldType::Text),
        ),
    ] {
        if create {
            s.columns.insert(role, def.name.clone());
            additions.push(def);
        }
    }
    define(tx, profile, &s.summary, additions, create).await?;
    let summary = local(tx, profile, &s.summary).await?;
    if create {
        crate::table_definition::lifecycle_policy::restore_lifecycle_policy_in_tx(
            tx,
            summary,
            &common::lifecycle_policy::TableLifecyclePolicy {
                owner_link_column: Some(s.columns[&SummaryOwner].clone()),
                ..Default::default()
            },
        )
        .await?;
    }
    if let Some(other) = existing.first() {
        let shared = other.spec(tx).await?;
        s.rates = shared.rates;
        for (role, _) in rates::declarations() {
            s.columns.insert(role, shared.columns[&role].clone());
        }
    } else {
        s.rates = s.rates_table().into();
    }
    let new_rates = crate::catalog::repo::tables::find_visible(&mut **tx, profile, &s.rates)
        .await
        .map_err(internal)?
        .is_none();
    if new_rates {
        let defs = rate_columns(&mut s);
        define(tx, profile, &s.rates, defs, true).await?
    } else if existing.is_empty() {
        let missing = missing_rate_columns(tx, profile, &mut s).await?;
        define(tx, profile, &s.rates, missing, false).await?;
    }
    let rates = local(tx, profile, &s.rates).await?;
    let family = Family {
        header,
        lines,
        summary,
        rates,
        fixed_currency,
    };
    if BTreeSet::from(family.tables()).len() != 4
        || existing
            .iter()
            .any(|f| f.tables().contains(&summary) || family.tables().contains(&f.summary))
    {
        return Err(table_error("server-vat-table-used", &s.summary));
    }
    let fields = resolve(tx, &family, &s).await?;
    sqlx::query(
        "INSERT INTO vat_documents (schema_id, header, lines, summary, rates, fixed_currency)
         VALUES ($1, $2, $3, $4, $5, $6)",
    )
    .bind(schema)
    .bind(header)
    .bind(lines)
    .bind(summary)
    .bind(rates)
    .bind(&family.fixed_currency)
    .execute(&mut **tx)
    .await
    .map_err(internal)?;
    for (role, id) in fields {
        sqlx::query("INSERT INTO vat_columns (header,role,column_id) VALUES ($1,$2,$3)")
            .bind(header)
            .bind(role as i32)
            .bind(id)
            .execute(&mut **tx)
            .await
            .map_err(internal)?;
    }
    if new_rates || (seed_created_rates && existing.is_empty()) {
        rates::seed(tx, &family).await?
    }
    graph::watch(tx, &family).await?;
    graph::sync_triggers(tx).await?;
    adopt(tx, &family, actor).await
}
