//! Document VAT is independent of the selected document renderer.
mod blueprint;
mod configuration;
pub mod grpc;
mod projection;
mod rates;
mod recalculate;

use crate::capabilities::contracts::*;
use crate::error::internal;
use crate::table_definition::models::{ColumnSemantics, column_semantics};
use common::field_type::FieldType;
use common::proto::kompress::vat::{self as api, Role};
use sqlx::{PgConnection, PgPool, Postgres, Transaction};
use tonic::{Code, Status};

type Tx<'a, 'b> = &'a mut Transaction<'b, Postgres>;
const ID: &str = "vat";
const TOTALS: [Role; 5] = [
    Role::Net,
    Role::Tax,
    Role::Gross,
    Role::LineTotal,
    Role::Payable,
];

fn invalid() -> Status {
    crate::i18n::status(Code::InvalidArgument, "server-vat-config")
}
fn protected() -> Status {
    crate::i18n::status(Code::FailedPrecondition, "server-vat-protected")
}
fn readonly() -> Status {
    crate::i18n::status(Code::FailedPrecondition, "server-vat-read-only")
}

#[derive(Clone, Copy)]
pub(crate) struct VatCapability;

impl Capability for VatCapability {
    type DefinitionState = ();
    type WriteState = ();
    type WriteOutput = ();
    type RowOptions = ();
    type ValueBinding = ();
    type IndexProjection = ();
    type PublicProjection = ();
    type ProfileBlueprint = blueprint::VatBlueprint;

    fn id(&self) -> &'static str {
        ID
    }
    fn migrations(&self) -> Option<sqlx::migrate::Migrator> {
        Some(sqlx::migrate!("./migrations/modules/vat"))
    }
    fn profile_blueprint(&self) -> Option<Self::ProfileBlueprint> {
        Some(blueprint::VatBlueprint)
    }

    async fn activate(&self, _tx: Tx<'_, '_>, context: ModuleContext<'_>) -> Result<(), Status> {
        if context.global {
            return Err(invalid());
        }
        Ok(())
    }
    async fn validate_deactivation(
        &self,
        tx: Tx<'_, '_>,
        context: ModuleContext<'_>,
    ) -> Result<(), Status> {
        if !configuration::all(tx, context.schema_id).await?.is_empty() {
            return Err(protected());
        }
        Ok(())
    }
    async fn delete_profile(&self, tx: Tx<'_, '_>, schema: i64) -> Result<(), Status> {
        sqlx::query("DELETE FROM vat_documents WHERE schema_id = $1")
            .bind(schema)
            .execute(&mut **tx)
            .await
            .map_err(internal)?;
        Ok(())
    }
    async fn profile_copy(
        &self,
        tx: Tx<'_, '_>,
        phase: ProfileCopyPhase,
        context: &ProfileCopyContext<'_>,
    ) -> Result<(), Status> {
        blueprint::copy(tx, phase, context).await
    }
    async fn row_input(
        &self,
        conn: &mut PgConnection,
        input: &mut RowInput<'_, ()>,
    ) -> Result<(), Status> {
        guard(
            conn,
            input.table.table_definition_id,
            input.data.keys().map(String::as_str).collect(),
        )
        .await
    }
    async fn prepare_write(
        &self,
        tx: Tx<'_, '_>,
        input: &mut RowInput<'_, ()>,
    ) -> Result<Option<()>, Status> {
        // Lock before the writer starts taking shared locks to pin linked versions.
        if input.mutation == RowMutation::Insert {
            let owners: Vec<(i64, String)> = sqlx::query_as(
                "SELECT d.header, c.physical_name FROM vat_documents d JOIN vat_columns v ON v.header = d.header
                 JOIN table_definition_columns c ON c.id = v.column_id
                 WHERE d.lines = $1 AND v.role = $2 ORDER BY d.header",
            )
            .bind(input.table.table_definition_id)
            .bind(Role::Owner as i32)
            .fetch_all(&mut **tx)
            .await
            .map_err(internal)?;
            for (header, link) in owners {
                if let Some(id) = input
                    .data
                    .get(&link)
                    .and_then(crate::tables_data::row_locks::linked_row_id)
                {
                    let source =
                        crate::catalog::shared::table_source::load(&mut **tx, header).await?;
                    sqlx::query(sqlx::AssertSqlSafe(format!(
                        "SELECT id FROM {} WHERE id = $1 FOR UPDATE",
                        source.physical_relation()
                    )))
                    .bind(id)
                    .execute(&mut **tx)
                    .await
                    .map_err(internal)?;
                }
            }
        }
        Ok(None)
    }
    async fn row(
        &self,
        tx: Tx<'_, '_>,
        phase: RowPhase,
        context: &RowContext<'_, ()>,
    ) -> Result<Option<()>, Status> {
        if phase == RowPhase::BeforeWrite {
            if context.mutation == RowMutation::Delete {
                guard(tx, context.table.table_definition_id, vec![]).await?;
            }
        } else if !context.table.is_global {
            Box::pin(recalculate::written(tx, context)).await?;
        }
        Ok(None)
    }
    async fn column_metadata(
        &self,
        pool: &PgPool,
        ids: &[i64],
    ) -> Result<Vec<(i64, String, ColumnSemantics)>, Status> {
        let rows: Vec<(i64, String)> = sqlx::query_as(
            "SELECT c.table_definition_id, c.physical_name FROM table_definition_columns c
             WHERE c.table_definition_id = ANY($1)
               AND (EXISTS (SELECT 1 FROM vat_documents WHERE summary = c.table_definition_id)
                 OR EXISTS (SELECT 1 FROM vat_columns WHERE column_id = c.id AND role = ANY($2)))",
        )
        .bind(ids)
        .bind(TOTALS.map(|r| r as i32).as_slice())
        .fetch_all(pool)
        .await
        .map_err(internal)?;
        Ok(rows
            .into_iter()
            .map(|(table, column)| {
                (
                    table,
                    column,
                    ColumnSemantics {
                        read_only: true,
                        ..column_semantics(&FieldType::Numeric, None)
                    },
                )
            })
            .collect())
    }
    async fn column_restrictions(
        &self,
        connection: &mut PgConnection,
        table: i64,
    ) -> Result<Vec<(i64, ColumnRestrictions)>, Status> {
        let ids: Vec<i64> = sqlx::query_scalar(
            "SELECT DISTINCT c.id FROM table_definition_columns c
             JOIN vat_columns v ON v.column_id = c.id WHERE c.table_definition_id = $1",
        )
        .bind(table)
        .fetch_all(connection)
        .await
        .map_err(internal)?;
        Ok(ids
            .into_iter()
            .map(|id| {
                (
                    id,
                    ColumnRestrictions {
                        remove_error: Some("server-vat-protected"),
                        ..Default::default()
                    },
                )
            })
            .collect())
    }
    async fn definition(
        &self,
        tx: Tx<'_, '_>,
        phase: DefinitionPhase,
        context: DefinitionContext<'_>,
        _columns: &[crate::table_definition::managed_table::ManagedColumnDefinition],
        _state: Option<&()>,
    ) -> Result<(), Status> {
        let Some(id) = context.table_definition_id else {
            return Ok(());
        };
        if matches!(
            phase,
            DefinitionPhase::BeforeDelete | DefinitionPhase::AfterChange
        ) {
            for binding in configuration::all(tx, context.schema_id).await? {
                if binding.tables().contains(&id) {
                    if phase == DefinitionPhase::BeforeDelete {
                        return Err(protected());
                    }
                    configuration::validate(tx, &binding).await?;
                }
            }
        }
        Ok(())
    }
}

async fn guard(conn: &mut PgConnection, table: i64, names: Vec<&str>) -> Result<(), Status> {
    let blocked: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM vat_documents WHERE summary = $1)
             OR EXISTS (SELECT 1 FROM vat_columns v JOIN table_definition_columns c ON c.id = v.column_id
                        WHERE v.header = $1 AND c.physical_name = ANY($2) AND v.role = ANY($3))")
        .bind(table)
        .bind(names)
        .bind(TOTALS.map(|r| r as i32).as_slice())
        .fetch_one(conn)
        .await
        .map_err(internal)?;
    if blocked {
        return Err(readonly());
    }
    Ok(())
}

pub(crate) async fn guard_script(tx: Tx<'_, '_>, table: i64, column: &str) -> Result<(), Status> {
    if crate::capabilities::for_table_on(tx, table)
        .await?
        .contains(ID)
    {
        guard(tx, table, vec![column]).await?;
    }
    Ok(())
}

pub(crate) async fn before_issue(
    tx: Tx<'_, '_>,
    schema: i64,
    source: &common::proto::kompress::document_data::SourceRecord,
) -> Result<(), Status> {
    if crate::capabilities::for_table_on(tx, source.table_def_id)
        .await?
        .contains(ID)
    {
        recalculate::check_issue(tx, schema, source.table_def_id, source.record_id).await?;
    }
    Ok(())
}

pub(crate) async fn calculated_columns(
    conn: &mut PgConnection,
    table: i64,
) -> Result<Vec<String>, Status> {
    if !crate::capabilities::for_table_on(conn, table)
        .await?
        .contains(ID)
    {
        return Ok(vec![]);
    }
    sqlx::query_scalar(
        "SELECT c.physical_name FROM table_definition_columns c
         WHERE c.table_definition_id = $1 AND (EXISTS (SELECT 1 FROM vat_documents WHERE summary = $1)
             OR EXISTS (SELECT 1 FROM vat_columns WHERE column_id = c.id AND role = ANY($2)))")
        .bind(table)
        .bind(TOTALS.map(|r| r as i32).as_slice())
        .fetch_all(conn)
        .await
        .map_err(internal)
}

pub(crate) async fn shared_input(
    tx: Tx<'_, '_>,
    context: &RowContext<'_, ()>,
) -> Result<(), Status> {
    let profiles: Vec<(i64,String)> = sqlx::query_as(
        "WITH RECURSIVE linked(id) AS (
             SELECT $1::bigint
             UNION
             SELECT l.source_table_id FROM linked JOIN table_definition_links l ON l.linked_table_id = linked.id
             WHERE l.mode = $2
         )
         SELECT DISTINCT s.id, s.name FROM linked
         JOIN table_definitions t ON t.id = linked.id
         JOIN schemas s ON s.id = t.schema_id
         JOIN profile_modules p ON p.scope_name = s.name AND p.module_id = $3
         WHERE NOT t.deleted ORDER BY s.id")
        .bind(context.table.table_definition_id)
        .bind(common::proto::kompress::table_definition::LinkMode::Lookup as i16)
        .bind(ID).fetch_all(&mut **tx).await.map_err(internal)?;
    for (schema, profile) in profiles {
        Box::pin(recalculate::written_in(tx, context, schema, &profile)).await?;
    }
    Ok(())
}

pub(crate) async fn computed_inputs(
    tx: Tx<'_, '_>,
    profile: &str,
    touched: &std::collections::BTreeSet<(i64, i64)>,
    actor: Option<uuid::Uuid>,
) -> Result<(), Status> {
    if touched.is_empty() {
        return Ok(());
    }
    let local = crate::capabilities::for_profile_on(tx, profile)
        .await?
        .contains(ID);
    for &(table, id) in touched {
        if !local
            && !sqlx::query_scalar::<_, bool>(
                "SELECT is_global FROM table_definitions WHERE id = $1",
            )
            .bind(table)
            .fetch_one(&mut **tx)
            .await
            .map_err(internal)?
        {
            continue;
        }
        let source = crate::catalog::shared::table_source::load(&mut **tx, table).await?;
        let qualified = source.read_sql();
        let context = RowContext {
            table: TableContext {
                is_global: source.schema == crate::catalog::repo::profiles::GLOBAL_SCHEMA_NAME,
                schema_id: source.schema_id,
                profile_name: profile,
                table_definition_id: table,
                table_name: &source.relation,
                qualified_table: &qualified,
            },
            mutation: RowMutation::Update,
            record_id: Some(id),
            revision: 0,
            actor_id: actor,
            previous: None,
            changes: None,
            options: None,
        };
        if context.table.is_global {
            shared_input(tx, &context).await?;
        } else {
            Box::pin(recalculate::written(tx, &context)).await?;
        }
    }
    Ok(())
}
