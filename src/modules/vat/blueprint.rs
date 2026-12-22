use super::*;
use crate::capabilities::TableContract;
use common::{alias::canonical_table_name, blueprint::BlueprintSettings};
use configuration::Spec;
use serde::Serialize;
use std::collections::BTreeSet;

pub(crate) struct VatBlueprint;
const KEY: &str = "vat_documents";

fn decode(settings: &BlueprintSettings) -> Result<Vec<Spec>, Status> {
    let Some(value) = settings.get(KEY) else {
        return Ok(vec![]);
    };
    let specs: Vec<Spec> = serde_json::from_value(value.clone()).map_err(|_| invalid())?;
    let mut headers = BTreeSet::new();
    for spec in &specs {
        if spec.header.is_empty()
            || spec.lines.is_empty()
            || !headers.insert(canonical_table_name(&spec.header))
            || spec.fixed_currency.is_empty() != spec.columns.contains_key(&Role::Currency)
            || [
                Role::Date,
                Role::Owner,
                Role::Rate,
                Role::Amount,
                Role::Category,
            ]
            .iter()
            .any(|r| !spec.columns.contains_key(r))
        {
            return Err(invalid());
        }
    }
    Ok(specs)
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
        let mut steps = Vec::new();
        for spec in decode(settings)? {
            let resource = format!("vat/{}", spec.header);
            if let Some(found) = current
                .iter()
                .find(|f| canonical_table_name(&f.header) == canonical_table_name(&spec.header))
            {
                steps.push(if found == &spec {
                    BlueprintStep::Reuse {
                        resource,
                        detail: crate::i18n::text("server-vat-binding"),
                    }
                } else {
                    BlueprintStep::Conflict {
                        resource,
                        detail: crate::i18n::text("server-vat-protected"),
                    }
                });
            } else {
                let seed = context
                    .created_tables
                    .iter()
                    .any(|t| !t.global && t.name == spec.rates);
                steps.push(BlueprintStep::Execute(Install { spec, seed }));
            }
        }
        Ok(steps)
    }
}

#[derive(Serialize)]
pub(crate) struct Install {
    spec: Spec,
    seed: bool,
}
impl BlueprintOperation for Install {
    fn phase(&self) -> BlueprintImportPhase {
        BlueprintImportPhase::AfterScripts
    }
    fn action(&self) -> BlueprintAction {
        BlueprintAction {
            action: BlueprintActionKind::Create,
            resource: format!("vat/{}", self.spec.header),
            detail: crate::i18n::text("server-vat-binding"),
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
        .await?;
        Ok(BlueprintApplyResult::default())
    }
}
pub(super) async fn copy(
    tx: Tx<'_, '_>,
    phase: ProfileCopyPhase,
    context: &ProfileCopyContext<'_>,
) -> Result<(), Status> {
    if phase == ProfileCopyPhase::AfterScripts {
        for spec in capture(tx, context.source_schema_id, context.source_table_ids).await? {
            configuration::enable(
                tx,
                context.target_schema_id,
                context.target_profile_name,
                spec,
                true,
                None,
            )
            .await?;
        }
    }
    Ok(())
}
