use super::*;
use crate::capabilities::TableContract;
use common::{
    alias::{canonical_alias, canonical_table_name},
    blueprint::{BlueprintSettings, TableDeclaration},
};
use configuration::{Part, Spec, part};
use serde::Serialize;
use std::collections::BTreeSet;

pub(crate) struct VatBlueprint;
const KEY: &str = "vat_documents";

fn decode(settings: &BlueprintSettings) -> Result<Vec<Spec>, Status> {
    let Some(value) = settings.get(KEY) else {
        return Ok(vec![]);
    };
    let specs: Vec<Spec> = serde_json::from_value(value.clone()).map_err(configuration::unknown_setting)?;
    let mut headers = BTreeSet::new();
    for spec in &specs {
        spec.check()?;
        if !headers.insert(canonical_table_name(&spec.header)) {
            return Err(configuration::table_error("server-vat-already", &spec.header));
        }
    }
    Ok(specs)
}

/// The columns a preset declares itself. A column the server added to a declared table would
/// make the table differ from its declaration, and the next import of the same preset a conflict.
const DECLARED: [Role; 13] = [
    Role::Date,
    Role::Amount,
    Role::Rate,
    Role::Category,
    Role::Net,
    Role::Tax,
    Role::Gross,
    Role::SummaryOwner,
    Role::SummaryCategory,
    Role::SummaryRate,
    Role::Base,
    Role::Vat,
    Role::Currency,
];

fn check_columns(spec: &Spec, tables: &[TableDeclaration], created: Option<&CreatedTables>) -> Result<(), Status> {
    let find = |name: &str| {
        tables.iter().find(|table| !table.global && canonical_table_name(&table.name) == canonical_table_name(name))
    };
    for role in DECLARED {
        let left_out = match role {
            Role::Currency => !spec.fixed_currency.is_empty(),
            _ => part(role) == Part::Summary && spec.summary.is_empty(),
        };
        if !left_out && !spec.columns.contains_key(&role) {
            return Err(configuration::needs_column(role));
        }
    }
    for (&role, name) in &spec.columns {
        let table = match part(role) {
            Part::Header => &spec.header,
            Part::Lines => &spec.lines,
            Part::Summary => &spec.summary,
            // An existing rates table is looked at when the import is planned.
            Part::Rates if find(spec.rates_table()).is_some() => spec.rates_table(),
            Part::Rates => continue,
        };
        if table.is_empty() {
            continue;
        }
        let declaration = find(table).ok_or_else(|| configuration::table_error("server-vat-missing-table", table))?;
        let refuse = |key| Err(configuration::mismatch(key, table, name, &configuration::expected_type(role, spec)));
        let same = |other: &str| canonical_alias(other) == canonical_alias(name);
        let Some(created) = created else {
            // Inputs can be generated during creation. VAT writes its outputs
            // directly, so the blueprint must already declare them.
            if configuration::is_output(role) && !declaration.columns.iter().any(|column| same(&column.name)) {
                return refuse("server-vat-missing-column");
            }
            continue;
        };
        let Some(column) = created.column(declaration, name) else {
            return refuse("server-vat-missing-column");
        };
        let target = column.field_type.link_target().map(canonical_table_name);
        if !configuration::fits(role, &column.field_type) || (role == Role::SummaryOwner && target != Some(canonical_table_name(&spec.header))) {
            return refuse("server-vat-column");
        }
        let required = declaration.validations.iter()
            .find(|validation| same(&validation.column))
            .and_then(|validation| validation.changes.get("required")?.as_bool())
            .unwrap_or(column.required);
        if required && configuration::CAN_BE_EMPTY.contains(&role) {
            return refuse("server-vat-required-column");
        }
        let computed = declaration.scripts.iter().any(|script| same(&script.column))
            || declaration.columns.iter().any(|other| same(&other.name) && other.linked_value.is_some());
        if computed && configuration::is_output(role) {
            return refuse("server-vat-computed-column");
        }
    }
    Ok(())
}

async fn capture(tx: Tx<'_, '_>, schema: i64, ids: &[i64]) -> Result<Vec<Spec>, Status> {
    let mut result = Vec::new();
    for family in configuration::all(tx, schema).await? {
        if ids.contains(&family.header) {
            result.push(family.spec(tx).await?);
        }
    }
    result.sort_by(|a, b| a.header.cmp(&b.header));
    Ok(result)
}

impl ProfileBlueprint for VatBlueprint {
    type ImportOperation = Install;
    fn fields(&self) -> &'static [&'static str] {
        &[KEY]
    }
    fn validate(&self, settings: &BlueprintSettings) -> Result<(), Status> {
        decode(settings).map(|_| ())
    }
    fn validate_tables(
        &self,
        settings: &BlueprintSettings,
        tables: &[TableDeclaration],
        created: &CreatedTables,
    ) -> Result<(), Status> {
        decode(settings)?.iter().try_for_each(|spec| check_columns(spec, tables, Some(created)))
    }
    async fn export(
        &self,
        tx: Tx<'_, '_>,
        schema: i64,
        ids: &[i64],
    ) -> Result<BlueprintSettings, Status> {
        Ok(BlueprintSettings::from([(
            KEY.into(),
            serde_json::to_value(capture(tx, schema, ids).await?).map_err(internal)?,
        )]))
    }
    async fn table_dependencies(
        &self,
        tx: Tx<'_, '_>,
        schema: i64,
        table: &TableContract,
    ) -> Result<Vec<(i64, String)>, Status> {
        if table.global {
            return Ok(vec![]);
        }
        let mut related = BTreeSet::new();
        for f in configuration::all(tx, schema).await? {
            let spec = f.spec(tx).await?;
            for (id, name) in
                f.tables()
                    .into_iter()
                    .zip([spec.header, spec.lines, spec.summary, spec.rates])
            {
                if id != f.rates && canonical_table_name(&name) == canonical_table_name(&table.name)
                {
                    related.extend(f.tables().into_iter().filter(|other| *other != id));
                }
            }
        }
        Ok(related
            .into_iter()
            .map(|id| (id, crate::i18n::text("server-vat-binding")))
            .collect())
    }
    async fn plan(
        &self,
        tx: Tx<'_, '_>,
        context: &BlueprintPlanContext<'_>,
        settings: &BlueprintSettings,
    ) -> Result<Vec<BlueprintStep<Install>>, Status> {
        let mut current = Vec::new();
        if let Some(schema) = context.target_schema_id {
            for family in configuration::all(tx, schema).await? {
                current.push(family.spec(tx).await?)
            }
        }
        let mut planned = context.created_tables.iter().filter(|table| !table.global)
            .map(|table| canonical_table_name(&table.name))
            .collect::<BTreeSet<_>>();
        let mut rates = current.first().map(|spec| spec.rates.clone());
        let mut steps = Vec::new();
        for spec in decode(settings)? {
            check_columns(&spec, context.tables, None)?;
            let resource = format!("vat/{}", spec.header);
            if let Some(found) = current
                .iter()
                .find(|f| canonical_table_name(&f.header) == canonical_table_name(&spec.header))
            {
                steps.push(if spec.describes(found) {
                    BlueprintStep::Reuse {
                        resource,
                        detail: crate::i18n::text("server-vat-binding"),
                    }
                } else {
                    BlueprintStep::Conflict {
                        resource,
                        detail: crate::i18n::text("server-vat-installed-differently"),
                    }
                });
                continue;
            }
            // All documents of a profile share one rates table.
            let shared = rates.get_or_insert_with(|| spec.rates_table().to_owned()).clone();
            let seed = context.created_tables.iter()
                .any(|table| !table.global && canonical_table_name(&table.name) == canonical_table_name(&shared));
            match preview(tx, context, &spec, &shared, &mut planned).await {
                Ok(tables) => steps.push(BlueprintStep::Execute(Install { spec, seed, tables })),
                Err(error) if matches!(error.code(), Code::Internal | Code::Aborted) => return Err(error),
                Err(error) => steps.push(BlueprintStep::Conflict { resource, detail: error.message().to_owned() }),
            }
        }
        Ok(steps)
    }
}

/// The tables the import adds on its own, or why it would fail.
async fn preview(
    tx: Tx<'_, '_>,
    context: &BlueprintPlanContext<'_>,
    spec: &Spec,
    rates: &str,
    planned: &mut BTreeSet<String>,
) -> Result<Vec<String>, Status> {
    let mut tables = Vec::new();
    let profile = context.target_profile_name;
    if spec.summary.is_empty() {
        let name = match context.target_schema_id {
            Some(_) => configuration::free_summary(tx, profile, &spec.header, planned).await?,
            None => format!("{}_vat", spec.header),
        };
        planned.insert(canonical_table_name(&name));
        tables.push(name);
    }
    if !planned.contains(&canonical_table_name(rates)) {
        let found = match context.target_schema_id {
            Some(_) => crate::catalog::repo::tables::find_visible(&mut **tx, profile, rates).await.map_err(internal)?.is_some(),
            None => false,
        };
        if found {
            configuration::missing_rate_columns(tx, profile, &mut Spec { rates: rates.into(), ..spec.clone() }).await?;
        } else {
            planned.insert(canonical_table_name(rates));
            tables.push(rates.into());
        }
    }
    let Some(schema) = context.target_schema_id else { return Ok(tables) };
    if context.created_tables.iter().any(|table| {
        [&spec.header, &spec.lines, &spec.summary].iter().any(|name| canonical_table_name(name) == canonical_table_name(&table.name))
    }) {
        return Ok(tables);
    }
    // The documents already exist, so only trying it tells whether their totals would be lost.
    let mut attempt = sqlx::Acquire::begin(&mut **tx).await.map_err(internal)?;
    let result = configuration::enable(&mut attempt, schema, profile, spec.clone(), false, None).await;
    attempt.rollback().await.map_err(internal)?;
    result?.refuse_loss()?;
    Ok(tables)
}

#[derive(Serialize)]
pub(crate) struct Install {
    spec: Spec,
    seed: bool,
    /// Tables the server adds to the declared ones.
    tables: Vec<String>,
}
impl BlueprintOperation for Install {
    fn phase(&self) -> BlueprintImportPhase {
        BlueprintImportPhase::AfterScripts
    }
    fn action(&self) -> BlueprintAction {
        BlueprintAction {
            action: BlueprintActionKind::Create,
            resource: format!("vat/{}", self.spec.header),
            detail: if self.tables.is_empty() {
                crate::i18n::text("server-vat-binding")
            } else {
                crate::i18n::text_args("server-vat-plan", &[("tables", self.tables.join(", "))])
            },
            differences: None,
        }
    }
    async fn execute(
        &self,
        tx: Tx<'_, '_>,
        context: &BlueprintImportContext<'_>,
    ) -> Result<BlueprintApplyResult, Status> {
        configuration::enable(
            tx,
            context.target_schema_id,
            context.target_profile_name,
            self.spec.clone(),
            self.seed,
            Some(context.actor),
        )
        .await?
        .refuse_loss()?;
        Ok(BlueprintApplyResult::default())
    }
}
/// The configurations whose tables are all copied, and the document tables of the others.
async fn copied(tx: Tx<'_, '_>, schema: i64, ids: &[i64]) -> Result<(Vec<Spec>, Vec<String>), Status> {
    let (mut whole, mut skipped) = (Vec::new(), Vec::new());
    for family in configuration::all(tx, schema).await? {
        let selected = family.tables().iter().filter(|table| ids.contains(table)).count();
        let spec = family.spec(tx).await?;
        if selected == family.tables().len() {
            whole.push(spec);
        } else if ids.contains(&family.header) || ids.contains(&family.lines) {
            skipped.push(spec.header);
        }
    }
    Ok((whole, skipped))
}

/// Copied document tables that are left without VAT, for the message of the copy.
pub(super) async fn copy_warnings(tx: Tx<'_, '_>, schema: i64, ids: &[i64]) -> Result<Vec<String>, Status> {
    let (_, skipped) = copied(tx, schema, ids).await?;
    Ok(skipped.into_iter().map(|table| crate::i18n::text_args("server-vat-copy-skipped", &[("table", table)])).collect())
}

pub(super) async fn copy(
    tx: Tx<'_, '_>,
    phase: ProfileCopyPhase,
    context: &ProfileCopyContext<'_>,
) -> Result<(), Status> {
    if phase == ProfileCopyPhase::AfterScripts {
        for spec in copied(tx, context.source_schema_id, context.source_table_ids).await?.0 {
            // Copied tables have no rows, so no total can be lost.
            configuration::enable(tx, context.target_schema_id, context.target_profile_name, spec, true, None).await?;
        }
    }
    Ok(())
}
