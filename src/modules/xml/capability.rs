use sqlx::{PgConnection, Postgres, Transaction};
use tonic::Status;

use crate::capabilities::contracts::{
    Capability, ColumnRestrictions, DefinitionContext, DefinitionPhase, ModuleContext,
};
use crate::catalog::shared::collection_route::{RouteCheck, Via};
use crate::table_definition::managed_table::ManagedColumnDefinition;

#[derive(Clone, Copy)]
pub(crate) struct XmlCapability;

// Repeat nodes store their own link. Resolve the implicit parent link the
// same way as export, including the enclosing scope of a nested repeat.
async fn parent_links(
    connection: &mut PgConnection,
    table: i64,
    check: RouteCheck,
) -> Result<Vec<(i64, Via)>, Status> {
    let tables = check.tables(connection, table).await?;
    let mappings = sqlx::query_as::<_, (i64, String)>(
        "SELECT m.schema_id, m.name FROM xml_mappings m
         WHERE EXISTS (SELECT 1 FROM xml_mapping_nodes n WHERE n.mapping_id = m.id AND n.repeat_table_id IS NOT NULL
                       AND (m.table_id = ANY($1) OR n.repeat_table_id = ANY($1)))",
    ).bind(&tables).fetch_all(&mut *connection).await.map_err(crate::error::internal)?;
    let mut links = Vec::new();
    for (schema, name) in mappings {
        let Some((_, template)) = check.resolve(super::service::mapping_on(connection, schema, &name).await)? else {
            continue;
        };
        for scope in &template.scopes {
            if let Some(parent) = scope.parent
                && let Some(via) = scope.route.as_ref().and_then(|route| route.via.as_ref())
            {
                links.push((template.scopes[parent].table_id, via.clone()));
            }
        }
    }
    Ok(links)
}

impl Capability for XmlCapability {
    type DefinitionState = ();
    type WriteState = ();
    type WriteOutput = ();
    type RowOptions = ();
    type ValueBinding = ();
    type IndexProjection = ();
    type PublicProjection = ();
    type ProfileBlueprint = super::blueprint::XmlBlueprint;

    fn id(&self) -> &'static str {
        super::ID
    }

    fn migrations(&self) -> Option<sqlx::migrate::Migrator> {
        Some(sqlx::migrate!("./migrations/modules/xml"))
    }

    fn profile_blueprint(&self) -> Option<Self::ProfileBlueprint> {
        Some(super::blueprint::XmlBlueprint)
    }

    async fn profile_copy(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: crate::capabilities::contracts::ProfileCopyPhase,
        context: &crate::capabilities::contracts::ProfileCopyContext<'_>,
    ) -> Result<(), Status> {
        super::blueprint::copy(tx, phase, context).await
    }

    async fn activate(
        &self,
        _tx: &mut Transaction<'_, Postgres>,
        context: ModuleContext<'_>,
    ) -> Result<(), Status> {
        if context.global {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-5a9e2d7c1b40",
            ));
        }
        Ok(())
    }

    async fn column_restrictions(
        &self,
        connection: &mut PgConnection,
        table_definition_id: i64,
    ) -> Result<Vec<(i64, ColumnRestrictions)>, Status> {
        let mut ids: Vec<i64> = sqlx::query_scalar!(
            "SELECT column_meta.id FROM table_definition_columns column_meta
             WHERE column_meta.table_definition_id = $1
               AND EXISTS (SELECT 1 FROM xml_mapping_nodes node WHERE node.column_id = column_meta.id OR node.via_column_id = column_meta.id)
             ORDER BY column_meta.id",
            table_definition_id,
        )
        .fetch_all(&mut *connection)
        .await
        .map_err(crate::error::internal)?;
        ids.extend(parent_links(connection, table_definition_id, RouteCheck::Columns).await?.into_iter()
            .filter_map(|(parent, via)| (parent == table_definition_id).then_some(via.column)));
        ids.sort_unstable();
        ids.dedup();
        Ok(ids
            .into_iter()
            .map(|id| {
                (
                    id,
                    ColumnRestrictions {
                        remove_error: Some(
                            "server-b8cdd95d5faf",
                        ),
                        ..Default::default()
                    },
                )
            })
            .collect())
    }

    async fn definition(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: DefinitionPhase,
        table: DefinitionContext<'_>,
        _columns: &[ManagedColumnDefinition],
        _state: Option<&()>,
    ) -> Result<(), Status> {
        let Some(table_id) = table.table_definition_id else {
            return Ok(());
        };
        if phase == DefinitionPhase::AfterChange && table.links_changed {
            parent_links(tx, table_id, RouteCheck::ChangeLinks).await?;
        }
        if phase == DefinitionPhase::BeforeDelete {
            let used: bool = sqlx::query_scalar!(
                r#"SELECT EXISTS (SELECT 1 FROM xml_mappings WHERE table_id = $1)
                     OR EXISTS (SELECT 1 FROM xml_mapping_nodes WHERE repeat_table_id = $1) AS "exists!""#,
                table_id,
            )
            .fetch_one(&mut **tx)
            .await
            .map_err(crate::error::internal)?;
            if used || parent_links(tx, table_id, RouteCheck::DeleteTable).await?.iter().any(|(_, via)| via.table == table_id) {
                return Err(crate::i18n::status(
                    tonic::Code::FailedPrecondition,
                    "server-6d2b8e4f0a17",
                ));
            }
        }
        Ok(())
    }
}
