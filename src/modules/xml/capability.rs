use sqlx::{PgConnection, Postgres, Transaction};
use tonic::Status;

use crate::capabilities::contracts::{
    Capability, ColumnRestrictions, DefinitionContext, DefinitionPhase, ModuleContext,
    TableGroup,
};
use crate::table_definition::managed_table::ManagedColumnDefinition;

#[derive(Clone, Copy)]
pub(crate) struct XmlCapability;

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

    fn table_group(&self) -> TableGroup {
        TableGroup::new(
            self.id(),
            "XML",
            &[("sk", "XML"), ("cs", "XML"), ("hu", "XML")],
        )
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
        let ids: Vec<i64> = sqlx::query_scalar!(
            "SELECT column_meta.id FROM table_definition_columns column_meta
             WHERE column_meta.table_definition_id = $1
               AND (EXISTS (SELECT 1 FROM xml_mapping_nodes node WHERE node.column_id = column_meta.id OR node.via_column_id = column_meta.id)
                    OR EXISTS (SELECT 1 FROM xml_link_pairs pair WHERE column_meta.id IN (pair.link_id, pair.source_id, pair.target_id)))
             ORDER BY column_meta.id",
            table_definition_id,
        )
        .fetch_all(connection)
        .await
        .map_err(crate::error::internal)?;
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
        if phase == DefinitionPhase::BeforeDelete {
            let used: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM xml_mappings WHERE table_id = $1)
                     OR EXISTS (SELECT 1 FROM xml_mapping_nodes WHERE repeat_table_id = $1)
                     OR EXISTS (
                         SELECT 1 FROM xml_link_pairs pair
                         JOIN table_definition_columns target ON target.id = pair.target_id
                         WHERE target.table_definition_id = $1
                     )
                     OR EXISTS (
                         SELECT 1 FROM xml_mapping_nodes node
                         JOIN table_definition_links link ON link.column_id = node.via_column_id
                         WHERE link.linked_table_id = $1
                     )",
            )
            .bind(table_id)
            .fetch_one(&mut **tx)
            .await
            .map_err(crate::error::internal)?;
            if used {
                return Err(crate::i18n::status(
                    tonic::Code::FailedPrecondition,
                    "server-6d2b8e4f0a17",
                ));
            }
        }
        Ok(())
    }
}
