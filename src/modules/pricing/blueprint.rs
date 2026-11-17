use sqlx::{Postgres, Transaction};
use tonic::Status;

use crate::capabilities::contracts::{
    BlueprintAction, BlueprintActionKind, BlueprintApplyResult, BlueprintImportContext,
    BlueprintImportPhase, BlueprintOperation, BlueprintPlanContext,
    BlueprintStep, ProfileBlueprint, ProfileCopyContext, ProfileCopyPhase,
};
use common::blueprint::{BlueprintSettings, TableContract};

use super::portable::{self, Configuration};

pub(crate) struct PricingBlueprint;

fn decode(settings: &BlueprintSettings) -> Result<Configuration, Status> {
    match settings.get("pricing") {
        None => Ok(Configuration::empty()),
        Some(value) => serde_json::from_value::<Configuration>(value.clone())
            .map_err(|error| {
                crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-b1fec7876410",
                    &[("detail0", format!("{}", error))],
                )
            })?
            .canonical(),
    }
}

fn validate_tables(configuration: &Configuration, tables: &[TableContract]) -> Result<(), Status> {
    for reference in configuration.table_references() {
        if !tables.iter().any(|table| {
            table.global == reference.global
                && common::alias::canonical_table_name(&table.name)
                    == common::alias::canonical_table_name(&reference.name)
        }) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-237a75bc84fb",
                &[("v0", format!("{}", reference.name))],
            ));
        }
    }
    for column in configuration.column_references() {
        let table = tables
            .iter()
            .find(|table| {
                table.global == column.table.global
                    && common::alias::canonical_table_name(&table.name)
                        == common::alias::canonical_table_name(&column.table.name)
            })
            .ok_or_else(|| {
                crate::i18n::status(tonic::Code::InvalidArgument, "server-d9ff0d0297d7")
            })?;
        if !table.columns.iter().any(|candidate| {
            common::alias::canonical_alias(&candidate.display_name)
                == common::alias::canonical_alias(&column.alias)
        }) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-f211f7eca4c5",
                &[
                    ("v0", format!("{}", table.name)),
                    ("v1", format!("{}", column.alias)),
                ],
            ));
        }
    }
    Ok(())
}

impl ProfileBlueprint for PricingBlueprint {
    type ImportOperation = PricingOperation;

    fn fields(&self) -> &'static [&'static str] {
        &["pricing"]
    }

    fn validate(&self, settings: &BlueprintSettings) -> Result<(), Status> {
        decode(settings).map(|_| ())
    }

    fn validate_tables(
        &self,
        settings: &BlueprintSettings,
        tables: &[TableContract],
    ) -> Result<(), Status> {
        validate_tables(&decode(settings)?, tables)
    }

    async fn export(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        schema_id: i64,
        table_ids: &[i64],
    ) -> Result<BlueprintSettings, Status> {
        let configuration = portable::capture(tx, schema_id, table_ids).await?;
        Ok(BlueprintSettings::from([(
            "pricing".into(),
            serde_json::to_value(configuration).map_err(crate::error::internal)?,
        )]))
    }

    async fn table_dependencies(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        schema: i64,
        table: &TableContract,
    ) -> Result<Vec<(i64, String)>, Status> {
        if table.global {
            return Ok(Vec::new());
        }
        let profile: String = sqlx::query_scalar("SELECT name FROM schemas WHERE id = $1")
            .bind(schema)
            .fetch_one(&mut **tx)
            .await
            .map_err(crate::error::internal)?;
        let resolved = crate::catalog::shared::table_resolution::resolve_visible_table(
            &mut **tx,
            &profile,
            &table.name,
        )
        .await?;
        let configuration = portable::capture(tx, schema, &[resolved.table_definition_id]).await?;
        let mut ids = std::collections::BTreeSet::new();
        for reference in configuration.table_references() {
            ids.insert(reference.resolve(&mut **tx, &profile).await?);
        }
        ids.remove(&resolved.table_definition_id);
        Ok(ids
            .into_iter()
            .map(|id| (id, "pricing configuration".to_owned()))
            .collect())
    }

    async fn plan(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: &BlueprintPlanContext<'_>,
        settings: &BlueprintSettings,
    ) -> Result<Vec<BlueprintStep<PricingOperation>>, Status> {
        let configuration = decode(settings)?;
        validate_tables(&configuration, context.tables)?;
        if configuration.is_empty() {
            return Ok(Vec::new());
        }
        if let Some(schema) = context.target_schema_id {
            let table_ids: Vec<i64> = sqlx::query_scalar(
                "SELECT id FROM table_definitions WHERE schema_id = $1 AND deleted = FALSE",
            )
            .bind(schema)
            .fetch_all(&mut **tx)
            .await
            .map_err(crate::error::internal)?;
            let current = portable::capture(tx, schema, &table_ids).await?;
            if current == configuration {
                return Ok(vec![BlueprintStep::Reuse {
                    resource: "pricing/setup".into(),
                    detail: "Pricing mappings, policies and list headers already match".into(),
                }]);
            }
            if !current.is_empty() {
                return Ok(vec![BlueprintStep::Conflict { resource: "pricing/setup".into(), detail: "Destination pricing setup differs; merge it explicitly in the configuration tables".into() }]);
            }
        }
        Ok(vec![BlueprintStep::Execute(PricingOperation {
            configuration,
        })])
    }
}

#[derive(serde::Serialize)]
pub(crate) struct PricingOperation {
    configuration: Configuration,
}

impl BlueprintOperation for PricingOperation {
    fn phase(&self) -> BlueprintImportPhase {
        BlueprintImportPhase::AfterTables
    }
    fn action(&self) -> BlueprintAction {
        BlueprintAction { differences: None, action: BlueprintActionKind::Create, resource: "pricing/setup".into(),
            detail: "Copy pricing mappings and policies; create draft list headers. Transfer price entries and customer assignments separately, then publish. Sale decisions and published history are not copied.".into() }
    }
    async fn execute(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: &BlueprintImportContext<'_>,
    ) -> Result<BlueprintApplyResult, Status> {
        portable::apply(
            tx,
            context.target_schema_id,
            context.target_profile_name,
            &self.configuration,
        )
        .await?;
        Ok(BlueprintApplyResult::default())
    }
}

pub(super) async fn copy(
    tx: &mut Transaction<'_, Postgres>,
    phase: ProfileCopyPhase,
    context: &ProfileCopyContext<'_>,
) -> Result<(), Status> {
    if phase != ProfileCopyPhase::AfterTables {
        return Ok(());
    }
    let configuration =
        portable::capture(tx, context.source_schema_id, context.source_table_ids).await?;
    portable::apply(
        tx,
        context.target_schema_id,
        context.target_profile_name,
        &configuration,
    )
    .await
}
