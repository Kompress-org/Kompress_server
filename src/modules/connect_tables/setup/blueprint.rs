use std::collections::HashSet;

use common::{
    alias::canonical_table_name, blueprint::BlueprintSettings,
    proto::kompress::connect_tables as api,
};
use serde::Serialize;
use serde_json::Value;
use sqlx::{PgConnection, Postgres, Transaction};
use tonic::Status;

use super::{
    catalog::{Catalog, Mode},
    invalid,
    references::{self, Reference},
    storage, validate,
};
use crate::capabilities::contracts::{
    BlueprintAction, BlueprintActionKind, BlueprintApplyResult, BlueprintImportContext,
    BlueprintImportPhase, BlueprintOperation, BlueprintPlanContext, BlueprintStep,
    ProfileBlueprint, ProfileCopyContext, ProfileCopyPhase, TableContract,
};
use crate::error::internal;

const FIELD: &str = "table_connections";

// Clear identities before comparing, copying or exporting a definition.
fn portable(mut def: api::Connection) -> Result<api::Connection, Status> {
    def.profile.clear();
    def.revision = 0;
    references::visit(&mut def, &mut clear_ids)?;
    Ok(def)
}

fn clear_ids(mut reference: Reference<'_>, _: references::Role) -> Result<(), Status> {
    reference.table()?.id = 0;
    if let Reference::Column(c) = reference {
        c.id = 0;
    }
    Ok(())
}

pub(super) fn portable_value(mut value: api::Value, source: &api::Table) -> Result<api::Value, Status> {
    references::value(&mut value, source, &mut clear_ids)?;
    Ok(value)
}

fn omit_defaults(value: &mut Value) {
    match value {
        Value::Array(values) => values.iter_mut().for_each(omit_defaults),
        Value::Object(object) => {
            if object.get("form_only") == Some(&Value::Bool(false)) {
                object.remove("form_only");
            }
            if object.get("seal_source") == Some(&Value::Bool(false)) {
                object.remove("seal_source");
            }
            // Older servers read a file without the second way of closing.
            if object.get("on_issue").and_then(Value::as_array).is_some_and(Vec::is_empty) {
                object.remove("on_issue");
            }
            if object.contains_key("name") {
                object.remove("id");
            }
            if object.get("lock_empty") == Some(&Value::Bool(false)) {
                object.remove("lock_empty");
            }
            object.remove("profile");
            object.remove("revision");
            object.retain(|_, v| !v.is_null());
            object.values_mut().for_each(omit_defaults);
        }
        _ => {}
    }
}

fn decode(settings: &BlueprintSettings) -> Result<Vec<api::Connection>, Status> {
    let Some(value) = settings.get(FIELD) else {
        return Ok(Vec::new());
    };
    let defs: Vec<api::Connection> =
        serde_json::from_value(value.clone()).map_err(|_| invalid())?;
    let mut names = HashSet::new();
    defs.into_iter()
        .map(|def| {
            if def.name.trim().is_empty()
                || def.groups.is_empty()
                || !names.insert(def.name.to_lowercase())
            {
                return Err(invalid());
            }
            portable(def)
        })
        .collect()
}

async fn install(
    conn: &mut PgConnection,
    schema: i64,
    profile: &str,
    mut def: api::Connection,
) -> Result<(), Status> {
    def.profile = profile.into();
    let catalog = Catalog::resolve(conn, schema, &mut def, Mode::Existing).await?;
    validate::check(&def, &catalog)?;
    storage::save(conn, schema, None, def).await?;
    Ok(())
}

// For partial exports a connection travels with the local tables it uses.
// Global references are shared, even when the profile is copied.
fn included(def: &mut api::Connection, selected: &[i64]) -> Result<bool, Status> {
    let mut included = true;
    references::visit(def, &mut |mut reference, _| {
        let table = reference.table()?;
        if !table.global {
            included &= selected.contains(&table.id);
        }
        Ok(())
    })?;
    Ok(included)
}

pub(in crate::modules::connect_tables) async fn copy(
    tx: &mut Transaction<'_, Postgres>,
    phase: ProfileCopyPhase,
    context: &ProfileCopyContext<'_>,
) -> Result<(), Status> {
    if phase == ProfileCopyPhase::AfterTables {
        for mut def in storage::read(tx, context.source_schema_id, None).await? {
            if included(&mut def, context.source_table_ids)? {
                install(
                    tx,
                    context.target_schema_id,
                    context.target_profile_name,
                    portable(def)?,
                )
                .await?;
            }
        }
    }
    Ok(())
}

pub(crate) struct ConnectionsBlueprint;

impl ProfileBlueprint for ConnectionsBlueprint {
    type ImportOperation = CreateConnection;

    fn fields(&self) -> &'static [&'static str] {
        &[FIELD]
    }

    fn validate(&self, settings: &BlueprintSettings) -> Result<(), Status> {
        decode(settings).map(|_| ())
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
        sqlx::query_as(
            "SELECT DISTINCT other.table_id, c.name
             FROM active_table_definitions t
             JOIN table_connection_tables own ON own.table_id = t.id
             JOIN table_connections c ON c.id = own.connection_id AND c.schema_id = $1
             JOIN table_connection_tables other ON other.connection_id = c.id AND other.table_id <> t.id
             WHERE t.schema_id = $1 AND t.canonical_table_name = $2
             ORDER BY other.table_id, c.name",
        ).bind(schema).bind(canonical_table_name(&table.name)).fetch_all(&mut **tx).await.map_err(internal)
    }

    async fn export(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        schema: i64,
        table_ids: &[i64],
    ) -> Result<BlueprintSettings, Status> {
        let mut definitions = Vec::new();
        for mut def in storage::read(tx, schema, None).await? {
            if included(&mut def, table_ids)? {
                definitions.push(portable(def)?);
            }
        }
        let mut settings = BlueprintSettings::new();
        if !definitions.is_empty() {
            let mut value = serde_json::to_value(definitions).map_err(internal)?;
            omit_defaults(&mut value);
            settings.insert(FIELD.into(), value);
        }
        Ok(settings)
    }

    async fn plan(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: &BlueprintPlanContext<'_>,
        settings: &BlueprintSettings,
    ) -> Result<Vec<BlueprintStep<CreateConnection>>, Status> {
        let incoming = decode(settings)?;
        if incoming.is_empty() {
            return Ok(Vec::new());
        }
        let existing = match context.target_schema_id {
            Some(schema) => storage::read(tx, schema, None)
                .await?
                .into_iter()
                .map(portable)
                .collect::<Result<Vec<_>, _>>()?,
            None => Vec::new(),
        };
        let mut steps = Vec::new();
        for def in incoming {
            let resource = format!("{}/{}", super::super::ID, def.name);
            steps.push(
                match existing
                    .iter()
                    .find(|item| item.name.to_lowercase() == def.name.to_lowercase())
                {
                    Some(saved) if saved == &def => BlueprintStep::Reuse {
                        resource,
                        detail: crate::i18n::text("server-connect-reuse"),
                    },
                    Some(_) => BlueprintStep::Conflict {
                        resource,
                        detail: crate::i18n::text("server-connect-conflict"),
                    },
                    None => BlueprintStep::Execute(CreateConnection(def)),
                },
            );
        }
        Ok(steps)
    }
}

#[derive(Serialize)]
pub(crate) struct CreateConnection(api::Connection);

impl BlueprintOperation for CreateConnection {
    fn phase(&self) -> BlueprintImportPhase {
        BlueprintImportPhase::AfterTables
    }

    fn action(&self) -> BlueprintAction {
        BlueprintAction {
            differences: None,
            action: BlueprintActionKind::Create,
            resource: format!("{}/{}", super::super::ID, self.0.name),
            detail: crate::i18n::text("server-connect-create"),
        }
    }

    async fn execute(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: &BlueprintImportContext<'_>,
    ) -> Result<BlueprintApplyResult, Status> {
        let mut def = self.0.clone();
        references::visit(&mut def, &mut |mut reference, _| {
            let table = reference.table()?;
            // The catalogue can resolve shared tables by name even outside this blueprint.
            if table.global {
                return Ok(());
            }
            table.id = *context
                .table_ids
                .get(&(table.global, canonical_table_name(&table.name)))
                .ok_or_else(|| super::problem("server-connect-reference", &table.name))?;
            Ok(())
        })?;
        install(
            tx,
            context.target_schema_id,
            context.target_profile_name,
            def,
        )
        .await?;
        Ok(BlueprintApplyResult::default())
    }
}
