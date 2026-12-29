use super::{
    definition::{self, Binding, visit},
    *,
};
use crate::{
    capabilities::contracts::{
        BlueprintAction, BlueprintActionKind, BlueprintApplyResult, BlueprintImportContext,
        BlueprintImportPhase, BlueprintOperation, BlueprintPlanContext, BlueprintStep,
        ProfileBlueprint, ProfileCopyContext, ProfileCopyPhase, TableContract,
    },
    error::{database, internal},
};
use common::{alias::canonical_table_name, blueprint::BlueprintSettings};
use serde::Serialize;
use sqlx::{PgConnection, Postgres, Transaction, types::Json};
use std::collections::BTreeSet;

fn portable(mut def: api::Definition) -> Result<api::Definition> {
    let transfer = def.transfer.as_mut().ok_or_else(invalid)?;
    transfer.profile.clear();
    transfer.revision = 0;
    visit(&mut def, |table, column| {
        if table.global || table.name.trim().is_empty() {
            return Err(invalid());
        }
        table.id = 0;
        if let Some(id) = column {
            *id = 0;
        }
        Ok(())
    })?;
    Binding::from(&def)?;
    Ok(def)
}

fn decode(settings: &BlueprintSettings) -> Result<Option<api::Definition>> {
    settings
        .get(ID)
        .map(|value| portable(serde_json::from_value(value.clone()).map_err(|_| invalid())?))
        .transpose()
}

async fn selected(
    db: &mut PgConnection,
    schema: i64,
    tables: &[i64],
) -> Result<Option<api::Definition>> {
    let Some(mut def) = definition::load(db, schema, None).await? else {
        return Ok(None);
    };
    let mut complete = true;
    visit(&mut def, |table, _| {
        complete &= tables.contains(&table.id);
        Ok(())
    })?;
    if complete {
        Ok(Some(portable(def)?))
    } else {
        Ok(None)
    }
}

async fn install(db: &mut PgConnection, schema: i64, mut def: api::Definition) -> Result<()> {
    definition::resolve(db, schema, &mut def).await?;
    let mut columns = BTreeSet::new();
    visit(&mut def, |_, id| {
        columns.extend(id.map(|id| *id));
        Ok(())
    })?;
    let binding = Binding::from(&def)?;
    sqlx::query(
        "INSERT INTO warehouse_dispatch (schema_id, order_table, posting_table, definition)
         VALUES ($1, $2, $3, $4)",
    )
    .bind(schema)
    .bind(binding.order.id)
    .bind(need(&binding.posting.table)?.id)
    .bind(Json(&def))
    .execute(&mut *db)
    .await
    .map_err(database)?;
    sqlx::query(
        "INSERT INTO warehouse_dispatch_columns (schema_id, column_id)
         SELECT $1, unnest($2::bigint[])",
    )
    .bind(schema)
    .bind(Vec::from_iter(columns))
    .execute(db)
    .await
    .map_err(database)?;
    Ok(())
}

pub(super) async fn copy(
    tx: &mut Transaction<'_, Postgres>,
    phase: ProfileCopyPhase,
    context: &ProfileCopyContext<'_>,
) -> Result<()> {
    if phase == ProfileCopyPhase::AfterScripts
        && let Some(def) = selected(tx, context.source_schema_id, context.source_table_ids).await?
    {
        install(tx, context.target_schema_id, def).await?;
    }
    Ok(())
}

pub(crate) struct DispatchBlueprint;

impl ProfileBlueprint for DispatchBlueprint {
    type ImportOperation = Configure;

    fn fields(&self) -> &'static [&'static str] {
        &[ID]
    }

    fn validate(&self, settings: &BlueprintSettings) -> Result<()> {
        decode(settings).map(|_| ())
    }

    async fn table_dependencies(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        schema: i64,
        table: &TableContract,
    ) -> Result<Vec<(i64, String)>> {
        if table.global {
            return Ok(Vec::new());
        }
        sqlx::query_as(
            "SELECT DISTINCT c.table_definition_id, w.definition #>> '{transfer,name}'
             FROM warehouse_dispatch w
             JOIN warehouse_dispatch_columns d ON d.schema_id = w.schema_id
             JOIN table_definition_columns c ON c.id = d.column_id
             JOIN active_table_definitions t ON t.schema_id = w.schema_id
             WHERE w.schema_id = $1 AND t.canonical_table_name = $2 AND c.table_definition_id <> t.id
               AND EXISTS (SELECT 1 FROM warehouse_dispatch_columns own
                           JOIN table_definition_columns f ON f.id = own.column_id
                           WHERE own.schema_id = w.schema_id AND f.table_definition_id = t.id)
             ORDER BY c.table_definition_id"
        ).bind(schema).bind(canonical_table_name(&table.name)).fetch_all(&mut **tx).await.map_err(database)
    }

    async fn export(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        schema: i64,
        tables: &[i64],
    ) -> Result<BlueprintSettings> {
        let mut settings = BlueprintSettings::new();
        if let Some(def) = selected(tx, schema, tables).await? {
            let mut value = serde_json::to_value(def).map_err(internal)?;
            crate::modules::connect_tables::omit_defaults(&mut value);
            settings.insert(ID.into(), value);
        }
        Ok(settings)
    }

    async fn plan(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: &BlueprintPlanContext<'_>,
        settings: &BlueprintSettings,
    ) -> Result<Vec<BlueprintStep<Configure>>> {
        let Some(incoming) = decode(settings)? else {
            return Ok(Vec::new());
        };
        let saved = match context.target_schema_id {
            Some(id) => definition::load(tx, id, None)
                .await?
                .map(portable)
                .transpose()?,
            None => None,
        };
        Ok(vec![match saved {
            Some(def) if def == incoming => BlueprintStep::Reuse {
                resource: ID.into(),
                detail: crate::i18n::text("server-dispatch-reuse"),
            },
            Some(_) => BlueprintStep::Conflict {
                resource: ID.into(),
                detail: crate::i18n::text("server-dispatch-conflict"),
            },
            None => BlueprintStep::Execute(Configure(incoming)),
        }])
    }
}

#[derive(Serialize)]
pub(crate) struct Configure(api::Definition);

impl BlueprintOperation for Configure {
    fn phase(&self) -> BlueprintImportPhase {
        BlueprintImportPhase::AfterScripts
    }

    fn action(&self) -> BlueprintAction {
        BlueprintAction {
            differences: None,
            action: BlueprintActionKind::Create,
            resource: ID.into(),
            detail: crate::i18n::text("server-dispatch-create"),
        }
    }

    async fn execute(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: &BlueprintImportContext<'_>,
    ) -> Result<BlueprintApplyResult> {
        let mut def = self.0.clone();
        visit(&mut def, |table, _| {
            table.id = *context
                .table_ids
                .get(&(false, canonical_table_name(&table.name)))
                .ok_or_else(invalid)?;
            Ok(())
        })?;
        install(tx, context.target_schema_id, def).await?;
        Ok(BlueprintApplyResult::default())
    }
}
