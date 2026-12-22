use crate::catalog::shared::table_resolution::ResolvedTable;
use crate::db::DatabaseContext;
use common::proto::kompress::table_definition::{
    GetTableDeletionPlanRequest, TableDeletionBlocker, TableDeletionBlockerKind as BlockerKind,
    TableDeletionPlan, TableDeletionRemoval, TableDeletionRemovalKind as RemovalKind,
};
use sqlx::{Postgres, Transaction};
use tonic::Status;

pub async fn get_table_deletion_plan(
    db: &DatabaseContext,
    request: GetTableDeletionPlanRequest,
) -> Result<TableDeletionPlan, Status> {
    use super::post_table_definition::{
        TableIdentifierKind, is_reserved_schema, validate_profile_scope, validate_table_identifier,
    };
    let profile = validate_profile_scope(&request.profile_name)?;
    if is_reserved_schema(&profile) {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-d00d91ff597c",
        ));
    }
    let table = validate_table_identifier(&request.table_name, TableIdentifierKind::UserTable)?;
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    let resolved =
        crate::catalog::shared::table_resolution::resolve_visible_table(&mut *tx, &profile, &table)
            .await?;
    let plan = build(&mut tx, &resolved).await?;
    tx.rollback().await.map_err(crate::error::internal)?;
    Ok(plan)
}

pub(crate) async fn build(
    tx: &mut Transaction<'_, Postgres>,
    table: &ResolvedTable,
) -> Result<TableDeletionPlan, Status> {
    let id = table.table_definition_id;
    let table_revision =
        crate::catalog::repo::tables::row_revision_by_id(&mut **tx, id)
            .await
            .and_then(crate::catalog::repo::required)
            .map_err(crate::error::internal)?;
    let mut plan = TableDeletionPlan {
        table_revision,
        ..Default::default()
    };
    let removals = sqlx::query!(
        r#"SELECT kind AS "kind!", display_name AS "display_name!", description AS "description!" FROM (
             SELECT 1 AS kind, c.ordinal, c.display_name, COALESCE(s.description, '') AS description
             FROM table_scripts s JOIN table_definition_columns c
               ON c.table_definition_id = s.table_definitions_id AND c.physical_name = s.target_column
             WHERE s.table_definitions_id = $1
             UNION ALL
             SELECT 2, c.ordinal, c.display_name, ''
             FROM table_validation_rules r JOIN table_definition_columns c
               ON c.table_definition_id = r.table_def_id AND c.physical_name = r.data_key
             WHERE r.table_def_id = $1
         ) removals ORDER BY ordinal, kind"#,
        id,
    ).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    for removal in removals {
        let kind = RemovalKind::try_from(removal.kind).map_err(crate::error::internal)?;
        plan.removals.push(TableDeletionRemoval {
            kind: kind as i32,
            column: removal.display_name,
            description: removal.description,
        });
    }
    if crate::catalog::shared::table_data_state::table_has_rows_in_tx(
        tx,
        &table.schema_name,
        &table.table_name,
    )
    .await?
        && !crate::capabilities::registry().has_only_prefilled_rows(tx, id).await?
    {
        plan.blockers.push(blocker(BlockerKind::HasRows));
    }
    let history: bool = sqlx::query_scalar!(
        r#"SELECT EXISTS (SELECT 1 FROM table_row_versions WHERE table_definition_id = $1) AS "exists!""#,
        id,
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    let audit_events: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM row_audit_events WHERE schema_id = $1 AND table_definition_id = $2)",
    )
    .bind(table.schema_id)
    .bind(id)
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    if history || audit_events {
        plan.blockers.push(blocker(BlockerKind::RowHistory));
    }
    let row_locks: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM table_row_locks WHERE schema_id = $1 AND table_definition_id = $2)",
    )
    .bind(table.schema_id)
    .bind(id)
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    if row_locks {
        let mut item = blocker(BlockerKind::Module);
        item.message = crate::i18n::text("server-table-deletion-row-locks");
        plan.blockers.push(item);
    }
    let catalog_dependencies = sqlx::query!(
        r#"SELECT DISTINCT dependency.kind AS "kind!", profile.name, owner.table_name,
                         COALESCE(c.display_name, '') AS "display_name!"
         FROM (
             SELECT 3 AS kind, l.source_table_id AS owner_id, l.column_id
             FROM table_definition_links l WHERE l.linked_table_id = $1
             UNION ALL
             SELECT 6, source.table_definition_id, source.id
             FROM table_definition_ledger_postings p
             JOIN table_definition_columns source ON source.id = p.source_column_id
             JOIN table_definition_columns target ON target.id IN (p.target_column_id, p.link_column_id, p.date_column_id)
             WHERE target.table_definition_id = $1
             UNION ALL
             SELECT 7, id, NULL FROM table_definitions WHERE root_table_definition_id = $1
             UNION ALL
             SELECT 6, contribution.source_table_definition_id, COALESCE(contribution.posting_column_id, script_column.id)
             FROM quantity_ledger_contributions contribution
             LEFT JOIN table_scripts script ON script.id = contribution.script_id
             LEFT JOIN table_definition_columns script_column
               ON script_column.table_definition_id = script.table_definitions_id AND script_column.physical_name = script.target_column
             WHERE contribution.target_table_definition_id = $1
             UNION ALL
             SELECT 6, contribution.source_table_definition_id, COALESCE(contribution.posting_column_id, script_column.id)
             FROM boolean_ledger_contributions contribution
             LEFT JOIN table_scripts script ON script.id = contribution.script_id
             LEFT JOIN table_definition_columns script_column
               ON script_column.table_definition_id = script.table_definitions_id AND script_column.physical_name = script.target_column
             WHERE contribution.target_table_definition_id = $1
             UNION ALL
             SELECT 6, contribution.source_table_definition_id, COALESCE(contribution.posting_column_id, script_column.id)
             FROM enum_ledger_contributions contribution
             LEFT JOIN table_scripts script ON script.id = contribution.script_id
             LEFT JOIN table_definition_columns script_column
               ON script_column.table_definition_id = script.table_definitions_id AND script_column.physical_name = script.target_column
             WHERE contribution.target_table_definition_id = $1
             UNION ALL
             SELECT 4, amount.table_definition_id, amount.id
             FROM table_definition_conversions conversion
             JOIN table_definition_columns amount ON amount.id = conversion.amount_column_id
             JOIN table_definition_columns dependency ON dependency.id IN (conversion.converted_column_id, conversion.link_column_id, conversion.date_column_id)
             WHERE dependency.table_definition_id = $1
         ) dependency
         JOIN table_definitions owner ON owner.id = dependency.owner_id
         JOIN schemas profile ON profile.id = owner.schema_id
         LEFT JOIN table_definition_columns c ON c.id = dependency.column_id
         WHERE owner.id <> $1
         ORDER BY dependency.kind, profile.name, owner.table_name, COALESCE(c.display_name, '')"#,
        id,
    ).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    let mut dependencies = catalog_dependencies
        .into_iter()
        .map(|row| (row.kind, row.name, row.table_name, row.display_name))
        .collect::<Vec<_>>();
    let usage = crate::table_script::usage::TableUsage::load(tx, id).await?;
    for dependency in usage.deletion_uses(id)? {
        use crate::table_script::usage::TableUseKind;
        let kind = match dependency.kind {
            TableUseKind::LinkedValueSource => BlockerKind::LinkedValueSource,
            TableUseKind::ScriptReads => BlockerKind::ScriptReads,
        };
        dependencies.push((kind as i32, dependency.profile, dependency.table, dependency.column));
    }
    dependencies.sort();
    dependencies.dedup();
    for (kind, profile_name, table, column) in dependencies {
        let kind = BlockerKind::try_from(kind).map_err(crate::error::internal)?;
        plan.blockers.push(TableDeletionBlocker {
            kind: kind as i32,
            profile_name,
            table,
            column,
            message: String::new(),
        });
    }
    sqlx::query("SAVEPOINT deletion_plan_hooks")
        .execute(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
    let hooks = crate::capabilities::registry()
        .definition(
            tx,
            crate::capabilities::DefinitionPhase::BeforeDelete,
            crate::capabilities::DefinitionContext {
                schema_id: table.schema_id,
                profile_name: &table.schema_name,
                table_definition_id: Some(id),
                table_name: &table.table_name,
                global: table.is_global,
                profile_is_new: false,
                links_changed: false,
            },
            &[],
            None,
        )
        .await;
    sqlx::query("ROLLBACK TO SAVEPOINT deletion_plan_hooks")
        .execute(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
    sqlx::query("RELEASE SAVEPOINT deletion_plan_hooks")
        .execute(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
    if let Err(error) = hooks {
        let mut item = blocker(BlockerKind::Module);
        item.message = error.message().to_owned();
        plan.blockers.push(item);
    }
    Ok(plan)
}

fn blocker(kind: BlockerKind) -> TableDeletionBlocker {
    TableDeletionBlocker {
        kind: kind as i32,
        ..Default::default()
    }
}

pub(crate) fn blocker_message(item: &TableDeletionBlocker) -> Result<String, Status> {
    let kind = BlockerKind::try_from(item.kind).map_err(crate::error::internal)?;
    let key = match kind {
        BlockerKind::HasRows => "server-table-deletion-has-rows",
        BlockerKind::RowHistory => "server-table-deletion-history",
        BlockerKind::IncomingLink => "server-table-deletion-link",
        BlockerKind::LinkedValueSource => "server-table-deletion-source",
        BlockerKind::ScriptReads => "server-table-deletion-script",
        BlockerKind::LedgerPosting => "server-table-deletion-ledger",
        BlockerKind::CarriedTable => "server-table-deletion-carried",
        BlockerKind::Module => return Ok(item.message.clone()),
        BlockerKind::Unspecified => {
            return Err(crate::error::internal("Unspecified deletion blocker"));
        }
    };
    Ok(crate::i18n::text_args(
        key,
        &[
            ("table", item.table.clone()),
            ("column", item.column.clone()),
        ],
    ))
}
