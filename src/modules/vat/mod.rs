//! Document VAT is independent of the selected document renderer.
mod blueprint;
mod calculate;
mod configuration;
pub mod grpc;
mod projection;
mod rates;


use crate::capabilities::contracts::*;
use crate::error::internal;
use crate::catalog::shared::{collection_route::collection_route, table_source::{self, quote}};
use crate::tables_data::row_locks::linked_row_id;
use calculate::{Calculator, Mode, Outcome};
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
            return Err(crate::i18n::status(Code::InvalidArgument, "server-vat-global-profile"));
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
        // A direct link can pin the invoice version FOR SHARE. Lock both
        // parents first so two line writers never upgrade competing shares.
        let table = input.table.table_definition_id;
        for family in configuration::all(tx, input.table.schema_id).await? {
            if family.lines != table { continue; }
            let route = collection_route(tx, table, family.header).await?;
            if route.via.is_some() { continue; }
            let old = input.previous.and_then(|row| row.get(&route.link)).and_then(linked_row_id);
            let new = input.data.get(&route.link).and_then(linked_row_id);
            let source = table_source::load(&mut **tx, family.header).await?;
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "SELECT id FROM {} WHERE id IN ($1, $2) ORDER BY id FOR UPDATE",
                source.physical_relation()
            )))
            .bind(old).bind(new).execute(&mut **tx).await.map_err(internal)?;
        }
        Ok(None)
    }
    async fn row(
        &self,
        tx: Tx<'_, '_>,
        phase: RowPhase,
        context: &RowContext<'_, ()>,
    ) -> Result<Option<()>, Status> {
        if phase == RowPhase::BeforeWrite && context.mutation == RowMutation::Delete {
            guard(tx, context.table.table_definition_id, vec![]).await?;
        }
        if phase == RowPhase::AfterWrite && let Some(id) = context.record_id {
            let table = context.table.table_definition_id;
            // Families and invoice ids are both visited in ascending order.
            for family in configuration::all(tx, context.table.schema_id).await? {
                if family.header != table && family.lines != table { continue; }
                let document = Calculator::load(tx, family).await?;
                let ids = if table == document.family.header {
                    vec![id]
                } else {
                    let route = &document.route;
                    let old = context.previous.and_then(|row| row.get(&route.link)).and_then(linked_row_id);
                    let parent = route.via.as_ref().map_or_else(|| "id".into(), |via| quote(&via.link));
                    // A soft-deleted line still carries the link it just left.
                    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                        "SELECT id FROM {} WHERE NOT deleted
                           AND {parent} IN ($1, (SELECT {} FROM {} WHERE id = $2)) ORDER BY id",
                        document.header.read_sql(), quote(&route.link), document.lines.read_sql()
                    )))
                    .bind(old).bind(id).fetch_all(&mut **tx).await.map_err(internal)?
                };
                for invoice in ids {
                    let mode = if table == document.family.lines {
                        Mode::Line(context.actor_id)
                    } else {
                        Mode::Save(context.actor_id)
                    };
                    Box::pin(document.invoice(tx, invoice, mode)).await?;
                }
            }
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
        let columns: Vec<(i64, bool)> = sqlx::query_as(
            "SELECT c.id, BOOL_OR(v.role = ANY($2)) FROM table_definition_columns c
             JOIN vat_columns v ON v.column_id = c.id WHERE c.table_definition_id = $1 GROUP BY c.id",
        )
        .bind(table)
        .bind(configuration::CAN_BE_EMPTY.map(|r| r as i32).as_slice())
        .fetch_all(connection)
        .await
        .map_err(internal)?;
        Ok(columns
            .into_iter()
            .map(|(id, can_be_empty)| {
                (
                    id,
                    ColumnRestrictions {
                        remove_error: Some("server-vat-protected"),
                        required_error: can_be_empty.then_some("server-vat-required-column"),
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

pub(crate) async fn inserts_document_rows(conn: &mut PgConnection, tables: &[i64]) -> Result<bool, Status> {
    sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM vat_documents WHERE header = ANY($1) OR lines = ANY($1))")
        .bind(tables).fetch_one(conn).await.map_err(internal)
}

async fn definition(tx: Tx<'_, '_>, table: i64) -> Result<Option<Calculator>, Status> {
    if !crate::capabilities::for_table_on(tx, table).await?.contains(ID) {
        return Ok(None);
    }
    match configuration::find(tx, table).await? {
        Some(family) => Calculator::load(tx, family).await.map(Some),
        None => Ok(None),
    }
}

pub(crate) async fn prepare(tx: Tx<'_, '_>, table: i64, id: i64) -> Result<(), Status> {
    if let Some(document) = definition(tx, table).await? {
        Box::pin(document.invoice(tx, id, Mode::Save(None))).await?;
    }
    Ok(())
}

pub(crate) async fn review_problem(
    tx: Tx<'_, '_>,
    source: &common::proto::kompress::document_data::SourceRecord,
) -> Result<Option<Status>, Status> {
    // Issue pins a version on the root. A manual lock alone does not.
    let mode = if source.row_version.is_some() { Mode::Issued } else { Mode::Review };
    if let Some(document) = definition(tx, source.table_def_id).await?
        && let Outcome::Calculated { result: Err(problem), .. } = document.invoice(tx, source.record_id, mode).await?
    {
        return Ok(Some(problem.status()));
    }
    Ok(None)
}

impl VatCapability {
    pub(crate) async fn copy_warnings(&self, tx: Tx<'_, '_>, schema: i64, ids: &[i64]) -> Result<Vec<String>, Status> {
        blueprint::copy_warnings(tx, schema, ids).await
    }

    /// The table may remain after the module has been switched off.
    pub(crate) async fn has_only_prefilled_rows(&self, conn: &mut PgConnection, table: i64) -> Result<bool, Status> {
        let installed: bool = sqlx::query_scalar("SELECT to_regclass('public.vat_seeds') IS NOT NULL")
            .fetch_one(&mut *conn).await.map_err(internal)?;
        Ok(installed && rates::unmodified(conn, table).await?)
    }

    pub(crate) async fn outputs(&self, conn: &mut PgConnection, table: i64) -> Result<crate::capabilities::runtime::Outputs, Status> {
        let whole_table = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM vat_documents WHERE summary = $1)")
            .bind(table).fetch_one(&mut *conn).await.map_err(internal)?;
        let columns = sqlx::query_scalar(
            "SELECT c.physical_name FROM table_definition_columns c
             WHERE c.table_definition_id = $1 AND ($2 OR EXISTS (
                 SELECT 1 FROM vat_columns WHERE column_id = c.id AND role = ANY($3)))")
            .bind(table).bind(whole_table)
            .bind(TOTALS.map(|r| r as i32).as_slice())
            .fetch_all(conn).await.map_err(internal)?;
        Ok(crate::capabilities::runtime::Outputs { whole_table, columns })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::modules::xml::tests::database::{PROFILE, create_table, insert, setup};
    use crate::tables_data::operations::post_table_data::requires_serializable_insert;
    use common::proto::kompress::document_data::SourceRecord;
    use Role::*;

    async fn shared_order(pool: &PgPool) -> (Calculator, SourceRecord, i64) {
        let (db, _) = setup(pool, &["vat"]).await;
        create_table(&db, "jobs", &[("Name", "text")]).await;
        create_table(&db, "bills", &[("Job", "link(jobs)"), ("Day", "date")]).await;
        create_table(&db, "items", &[("Job", "link(jobs)"), ("Net", "numeric"), ("Rate", "numeric")]).await;
        let mut tx = pool.begin().await.unwrap();
        let schema = crate::catalog::shared::table_resolution::require_data_scope(&mut *tx, PROFILE).await.unwrap();
        let spec = configuration::Spec {
            header: "bills".into(), lines: "items".into(), fixed_currency: "EUR".into(),
            summary: String::new(), rates: String::new(),
            columns: [(Date, "Day".into()), (Amount, "Net".into()), (Rate, "Rate".into())].into(),
        };
        configuration::enable(&mut tx, schema, PROFILE, spec, false, None).await.unwrap();
        let family = configuration::all(&mut tx, schema).await.unwrap().remove(0);
        let document = Calculator::load(&mut tx, family).await.unwrap();
        tx.commit().await.unwrap();
        let job = insert(&db, "jobs", &[("Name", "Order")]).await.to_string();
        let line = insert(&db, "items", &[("Job", &job), ("Net", "10"), ("Rate", "23")]).await;
        let record_id = insert(&db, "bills", &[("Job", &job), ("Day", "2025-01-01")]).await;
        let root = SourceRecord { table_def_id: document.family.header, record_id, ..Default::default() };
        (document, root, line)
    }

    #[sqlx::test(migrations = false)]
    async fn both_sides_of_a_shared_order_require_serializable_inserts(pool: PgPool) {
        let (document, _, _) = shared_order(&pool).await;
        let mut conn = pool.acquire().await.unwrap();
        for table in [document.family.header, document.family.lines] {
            assert!(requires_serializable_insert(&mut conn, &[table]).await.unwrap());
        }
        assert!(!requires_serializable_insert(&mut conn, &[document.family.rates]).await.unwrap());
    }

    #[sqlx::test(migrations = false)]
    async fn stale_review_distinguishes_draft_manual_lock_and_issue(pool: PgPool) {
        use crate::tables_data::{operations::row_lifecycle::manual_lock, row_locks};
        let (document, mut root, line) = shared_order(&pool).await;
        let mut tx = pool.begin().await.unwrap();
        assert!(review_problem(&mut tx, &root).await.unwrap().is_none());
        let mut summary_only = sqlx::Acquire::begin(&mut *tx).await.unwrap();
        let sql = format!("UPDATE {} SET {} = 0", document.summary.physical_relation(), document.fields.sql(Vat));
        sqlx::query(sqlx::AssertSqlSafe(sql)).execute(&mut *summary_only).await.unwrap();
        let problem = review_problem(&mut summary_only, &root).await.unwrap().unwrap();
        assert_eq!(problem.metadata().get("kompress-message-key").unwrap(), "server-vat-refresh");
        summary_only.rollback().await.unwrap();

        let sql = format!("UPDATE {} SET {} = 20 WHERE id = $1", document.lines.physical_relation(), document.fields.sql(Amount));
        sqlx::query(sqlx::AssertSqlSafe(sql)).bind(line).execute(&mut *tx).await.unwrap();
        let problem = review_problem(&mut tx, &root).await.unwrap().unwrap();
        assert_eq!(problem.metadata().get("kompress-message-key").unwrap(), "server-vat-refresh");
        row_locks::acquire_row_lock(&mut tx, &document.header, document.header.schema_id, root.table_def_id,
            root.record_id, manual_lock(None, "Review")).await.unwrap();
        let problem = review_problem(&mut tx, &root).await.unwrap().unwrap();
        assert_eq!(problem.metadata().get("kompress-message-key").unwrap(), "server-vat-unlock");
        root.row_version = Some(1);
        assert!(review_problem(&mut tx, &root).await.unwrap().is_none());
    }

    #[sqlx::test(migrations = false)]
    async fn ledger_target_refresh_recalculates_vat_even_without_scripts(pool: PgPool) {
        let (document, root, line) = shared_order(&pool).await;
        let mut tx = pool.begin().await.unwrap();
        let sql = format!("UPDATE {} SET {} = 20 WHERE id = $1", document.lines.physical_relation(), document.fields.sql(Amount));
        sqlx::query(sqlx::AssertSqlSafe(sql)).bind(line).execute(&mut *tx).await.unwrap();
        crate::ledgers::refresh::recompute_targets(&mut tx, PROFILE, &[(document.family.lines, line)].into()).await.unwrap();
        let stored = projection::stored(&mut tx, &document, root.record_id).await.unwrap();
        let Outcome::Calculated { result: Ok(live), .. } = document.invoice(&mut tx, root.record_id, Mode::Read).await.unwrap()
            else { panic!("missing VAT") };
        assert!(stored.matches(Some(&live)));
    }
}
