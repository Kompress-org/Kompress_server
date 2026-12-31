use crate::capabilities::contracts::{
    Capability, ColumnRestrictions, DefinitionContext, DefinitionPhase, ModuleContext, ProfileCopyContext,
    ProfileCopyPhase, RowContext, RowMutation, RowPhase, TableGroup,
};
use crate::error::internal;
use crate::table_definition::managed_table::ManagedColumnDefinition;
use sqlx::{PgConnection, Postgres, Transaction};
use tonic::{Code, Status};

#[derive(Clone, Copy)]
pub(crate) struct ConnectTablesCapability;

impl Capability for ConnectTablesCapability {
    type DefinitionState = ();
    type WriteState = ();
    type WriteOutput = ();
    type RowOptions = ();
    type ValueBinding = ();
    type IndexProjection = ();
    type PublicProjection = ();
    type ProfileBlueprint = super::setup::blueprint::ConnectionsBlueprint;

    fn id(&self) -> &'static str {
        super::ID
    }

    fn table_group(&self) -> TableGroup {
        TableGroup::new(
            self.id(),
            "Connect tables",
            &[
                ("sk", "Prepojenie tabuliek"),
                ("cs", "Propojení tabulek"),
                ("hu", "Táblák összekapcsolása"),
            ],
        )
    }

    fn migrations(&self) -> Option<sqlx::migrate::Migrator> {
        Some(sqlx::migrate!("./migrations/modules/connect_tables"))
    }

    fn profile_blueprint(&self) -> Option<Self::ProfileBlueprint> {
        Some(super::setup::blueprint::ConnectionsBlueprint)
    }

    async fn profile_copy(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: ProfileCopyPhase,
        context: &ProfileCopyContext<'_>,
    ) -> Result<(), Status> {
        super::setup::blueprint::copy(tx, phase, context).await
    }

    async fn activate(
        &self,
        _: &mut Transaction<'_, Postgres>,
        context: ModuleContext<'_>,
    ) -> Result<(), Status> {
        if context.global {
            return Err(crate::i18n::status(
                Code::InvalidArgument,
                "server-connect-local",
            ));
        }
        Ok(())
    }

    async fn reserved_postings(
        &self,
        connection: &mut PgConnection,
        schema: i64,
    ) -> Result<Vec<(i64, String)>, Status> {
        use common::proto::kompress::{common::cell_value, connect_tables::{Connection, value}};
        use sqlx::types::Json;

        let definitions = sqlx::query_scalar::<_, Json<Connection>>(
            "SELECT definition FROM table_connections WHERE schema_id = $1",
        ).bind(schema).fetch_all(connection).await.map_err(internal)?;
        let mut reserved = Vec::new();
        for Json(def) in definitions {
            let sealed = def.groups.iter().flat_map(|g| &g.targets).flat_map(|t| t.on_seal.iter().chain(&t.on_issue));
            for pair in sealed.chain(def.button.iter().flat_map(|button| &button.on_success)) {
                if let Some(column) = &pair.column
                    && let Some(value::Kind::Fixed(cell)) = pair.value.as_ref().and_then(|v| v.kind.as_ref())
                    && let Some(cell_value::Kind::Text(text)) = &cell.kind
                {
                    reserved.push((column.id, text.clone()));
                }
            }
        }
        Ok(reserved)
    }

    async fn row(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: RowPhase,
        context: &RowContext<'_, ()>,
    ) -> Result<Option<()>, Status> {
        if phase == RowPhase::AfterWrite && context.mutation != RowMutation::Delete {
            super::review::guard_success(tx, context).await?;
        }
        Ok(None)
    }

    async fn column_lock_source(
        &self,
        db: &mut PgConnection,
        lock: &crate::tables_data::row_locks::RowLockRecord,
    ) -> Result<Option<i64>, Status> {
        if let Some((table, _)) = super::issued(lock).map(|(_, document)| document).or_else(|| super::held_by(lock)) {
            let table = crate::catalog::repo::tables::name_by_id(&mut *db, table).await.map_err(internal)?.unwrap_or_default();
            let key = if lock.owner_ref.starts_with("issued:") { "server-connect-final-letter" } else { "server-connect-sent" };
            return Err(crate::i18n::status_args(Code::FailedPrecondition, key, &[("table", table)]));
        }
        let Some((connection, source)) = super::review::lock_owner(lock) else {
            return Ok(None);
        };
        let found: Option<(i64, String, bool)> = sqlx::query_as(
            "SELECT c.source_id, t.table_name, (r.taken->>'sealed')::boolean
             FROM table_connections c
             JOIN table_connection_reviews r ON r.connection_id = c.id
             JOIN active_table_definitions t ON t.id = r.target_table
             WHERE c.id = $1 AND r.source_id = $2",
        )
        .bind(connection)
        .bind(source)
        .fetch_optional(db)
        .await
        .map_err(internal)?;
        match found {
            Some((_, table, true)) => Err(crate::i18n::status_args(
                Code::FailedPrecondition, "server-connect-final-letter", &[("table", table)],
            )),
            _ => Ok(found.map(|(source, _, _)| source)),
        }
    }

    async fn column_lock_inputs(
        &self,
        db: &mut PgConnection,
        lock: &crate::tables_data::row_locks::RowLockRecord,
    ) -> Result<Vec<crate::table_validation::calculated::InputSource>, Status> {
        super::review::lock_inputs(db, lock).await
    }

    async fn follows_import(&self, db: &mut PgConnection, table: i64) -> Result<bool, Status> {
        sqlx::query_scalar(
            "SELECT EXISTS (
               SELECT 1 FROM table_connection_tables t JOIN table_connections c ON c.id = t.connection_id
               WHERE t.table_id = $1 AND c.definition @? '$.groups[*].targets[*].pairs[*].value.kind.Remaining'
             )",
        )
        .bind(table)
        .fetch_one(db)
        .await
        .map_err(internal)
    }

    async fn record_inputs(
        &self,
        db: &mut PgConnection,
        columns: &std::collections::BTreeSet<(i64, String)>,
    ) -> Result<Vec<(i64, String)>, Status> {
        let (tables, names): (Vec<_>, Vec<_>) = columns.iter().cloned().unzip();
        sqlx::query_as(
            "SELECT DISTINCT t.table_id, f.physical_name
             FROM unnest($1::bigint[], $2::text[]) changed(table_id, name)
             JOIN table_connection_tables t ON t.table_id = changed.table_id
             JOIN table_connections c ON c.id = t.connection_id
             JOIN table_definition_columns f ON f.table_definition_id = t.table_id AND f.physical_name = changed.name
             JOIN table_connection_columns i ON i.connection_id = c.id AND i.column_id = f.id
             WHERE c.definition @> '{\"follow\":true}'
               AND (c.source_id = t.table_id OR EXISTS (
                   SELECT 1 FROM jsonb_array_elements(c.definition->'groups') g
                   WHERE g->>'each_of' IS NULL AND (
                       (g #>> '{each,table,id}')::bigint = t.table_id
                       OR EXISTS (SELECT 1 FROM jsonb_array_elements(g->'through') p WHERE (p #>> '{table,id}')::bigint = t.table_id)
                       OR jsonb_path_exists(g, '$.targets[*].**.Child.via.table.id ? (@ == $table)', jsonb_build_object('table', t.table_id))
                       OR jsonb_path_exists(g, '$.targets[*].pairs[*].value.kind.Remaining.via.table.id ? (@ == $table)', jsonb_build_object('table', t.table_id))
                   )
               ))",
        )
        .bind(tables).bind(names).fetch_all(db).await.map_err(internal)
    }

    async fn made_rows(
        &self,
        db: &mut PgConnection,
        table: i64,
        rows: &[i64],
    ) -> Result<crate::capabilities::contracts::MadeRows, Status> {
        super::review::made_rows(db, table, rows).await
    }

    fn record_event(
        &self,
        tx: &mut crate::tables_data::operations::row_batch::TransactionScope<'_, '_>,
        table: i64,
        row: i64,
        event: &mut crate::capabilities::contracts::RecordEvent<'_>,
    ) -> impl Future<Output = Result<(), Status>> {
        super::review::record_event(tx, table, row, event)
    }

    async fn column_restrictions(
        &self,
        connection: &mut PgConnection,
        table_id: i64,
    ) -> Result<Vec<(i64, ColumnRestrictions)>, Status> {
        let ids = sqlx::query_scalar(
            "SELECT id FROM table_definition_columns c
             WHERE table_definition_id = $1
               AND EXISTS (SELECT 1 FROM table_connection_columns WHERE column_id = c.id)",
        )
        .bind(table_id)
        .fetch_all(connection)
        .await
        .map_err(internal)?;
        Ok(ids
            .into_iter()
            .map(|id| {
                (
                    id,
                    ColumnRestrictions {
                        remove_error: Some("server-connect-in-use"),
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
        _: &[ManagedColumnDefinition],
        _: Option<&()>,
    ) -> Result<(), Status> {
        if phase == DefinitionPhase::BeforeDelete
            && let Some(id) = table.table_definition_id
        {
            let used: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM table_connection_tables WHERE table_id = $1)",
            )
            .bind(id)
            .fetch_one(&mut **tx)
            .await
            .map_err(internal)?;
            if used {
                return Err(crate::i18n::status(
                    Code::FailedPrecondition,
                    "server-connect-in-use",
                ));
            }
        }
        Ok(())
    }

    async fn validate_deactivation(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: ModuleContext<'_>,
    ) -> Result<(), Status> {
        let used: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM table_connections WHERE schema_id = $1)",
        )
        .bind(context.schema_id)
        .fetch_one(&mut **tx)
        .await
        .map_err(internal)?;
        if used {
            return Err(crate::i18n::status_args(
                Code::FailedPrecondition,
                "server-template-de9e7412d863",
                &[
                    ("v0", self.id().into()),
                    ("v1", context.profile_name.into()),
                ],
            ));
        }
        Ok(())
    }

    async fn delete_profile(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        schema_id: i64,
    ) -> Result<(), Status> {
        sqlx::query(
            "DELETE FROM table_row_locks l
             WHERE l.owner_module = $2 AND l.lock_level = 'columns' AND (l.schema_id = $1 OR EXISTS (
                 SELECT 1 FROM table_connections c WHERE c.schema_id = $1 AND l.owner_ref LIKE c.id::text || ':%'))",
        )
        .bind(schema_id)
        .bind(self.id())
        .execute(&mut **tx)
        .await
        .map_err(internal)?;
        sqlx::query("DELETE FROM table_connections WHERE schema_id = $1")
            .bind(schema_id)
            .execute(&mut **tx)
            .await
            .map_err(internal)?;
        Ok(())
    }
}
