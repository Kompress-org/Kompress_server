use crate::catalog::shared::table_resolution::ResolvedTable;
use crate::db::DatabaseContext;
use common::proto::kompress::table_definition::{
    GetTableDeletionPlanRequest, TableDeletionBlocker, TableDeletionBlockerKind as BlockerKind,
    TableDeletionNavigation, TableDeletionPlan, TableDeletionRemoval, TableDeletionRemovalKind as RemovalKind,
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
    plan_removal(tx, table, &[table.table_definition_id], None).await
}

/// Only a link or family relationship wholly inside the reviewed set is internal.
/// An outgoing link owns its generated back-reference, never the linked table.
pub(crate) async fn plan_removal(
    tx: &mut Transaction<'_, Postgres>,
    table: &ResolvedTable,
    removing: &[i64],
    preview_template_removal: Option<i64>,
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
    let physical_dependency: bool = sqlx::query_scalar(
        "SELECT EXISTS (
             SELECT 1 FROM pg_class physical WHERE physical.oid = to_regclass(format('%I.%I', $1::text, $2::text))
               AND (physical.relispartition
                 OR EXISTS (SELECT 1 FROM pg_inherits WHERE inhparent = physical.oid OR inhrelid = physical.oid)
                 OR EXISTS (
                     SELECT 1 FROM pg_depend dep WHERE dep.refclassid = 'pg_class'::regclass
                       AND dep.refobjid = physical.oid AND dep.classid = 'pg_rewrite'::regclass
                 )
                 OR EXISTS (
                     SELECT 1 FROM pg_constraint fk WHERE fk.contype = 'f' AND fk.confrelid = physical.oid
                       AND NOT EXISTS (
                           SELECT 1 FROM table_definitions owner JOIN schemas s ON s.id = owner.schema_id
                           WHERE owner.id = ANY($3) AND to_regclass(format('%I.%I', s.name, owner.table_name)) = fk.conrelid
                       )
                       AND NOT EXISTS (
                           SELECT 1 FROM table_definition_links l JOIN table_definitions owner ON owner.id = l.source_table_id
                           JOIN schemas s ON s.id = owner.schema_id
                           WHERE l.linked_table_id = $4 AND to_regclass(format('%I.%I', s.name, owner.table_name)) = fk.conrelid
                       )
                 ))
         )",
    ).bind(&table.schema_name).bind(&table.table_name).bind(removing).bind(id)
        .fetch_one(&mut **tx).await.map_err(crate::error::database)?;
    if physical_dependency {
        let mut item = blocker(BlockerKind::Module);
        item.message = crate::i18n::text("server-table-deletion-physical-dependency");
        plan.blockers.push(item);
    }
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
    // Recorded activity is history even when both endpoint tables are in
    // the same removal set. It must not disappear through either cascade.
    let contributed: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM quantity_ledger_contributions WHERE source_table_definition_id = $1 OR target_table_definition_id = $1)
             OR EXISTS (SELECT 1 FROM boolean_ledger_contributions WHERE source_table_definition_id = $1 OR target_table_definition_id = $1)
             OR EXISTS (SELECT 1 FROM enum_ledger_contributions WHERE source_table_definition_id = $1 OR target_table_definition_id = $1)",
    ).bind(id).fetch_one(&mut **tx).await.map_err(crate::error::database)?;
    if history || audit_events || contributed {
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
    let catalog_dependencies = sqlx::query_as::<_, (i32, String, String, String)>(
        r#"SELECT DISTINCT dependency.kind, profile.name, owner.table_name, COALESCE(c.display_name, '')
         FROM (
             SELECT 3 AS kind, l.source_table_id AS owner_id, l.column_id
             FROM table_definition_links l WHERE l.linked_table_id = $1
             UNION ALL
             SELECT 6, source.table_definition_id, source.id
             FROM table_definition_ledger_postings p
             JOIN table_definition_columns source ON source.id = p.source_column_id
             JOIN table_definition_columns target ON target.id IN (p.target_column_id, p.link_column_id, p.date_column_id)
             WHERE target.table_definition_id = $1
               AND NOT (source.table_definition_id = ANY($2) AND NOT EXISTS (
                   SELECT 1 FROM table_definition_columns member
                   WHERE member.id IN (p.link_column_id, p.target_column_id, p.date_column_id)
                     AND NOT (member.table_definition_id = ANY($2))
               ))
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
         ) dependency
         JOIN table_definitions owner ON owner.id = dependency.owner_id
         JOIN schemas profile ON profile.id = owner.schema_id
         LEFT JOIN table_definition_columns c ON c.id = dependency.column_id
         WHERE owner.id <> $1 AND NOT (dependency.kind IN (3, 7) AND owner.id = ANY($2))
         ORDER BY dependency.kind, profile.name, owner.table_name, COALESCE(c.display_name, '')"#,
    ).bind(id).bind(removing).fetch_all(&mut **tx).await.map_err(crate::error::database)?;
    let mut dependencies = catalog_dependencies;
    outgoing_navigations(tx, id, removing, &mut plan).await?;
    let usage = crate::table_script::usage::TableUsage::load(tx, id).await?;
    for dependency in usage.deletion_uses(id, removing)? {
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
                preview_template_removal,
                schema_id: table.schema_id,
                profile_name: &table.schema_name,
                table_definition_id: Some(id),
                table_name: &table.table_name,
                global: table.is_global,
                profile_is_new: false,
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

/// Navigation is virtual. Its authoritative identity is the FK to a specific
/// outgoing link, even when someone changed the displayed name or position.
async fn outgoing_navigations(
    tx: &mut Transaction<'_, Postgres>,
    source: i64,
    removing: &[i64],
    plan: &mut TableDeletionPlan,
) -> Result<(), Status> {
    let rows = sqlx::query_as::<_, (i64, String, String, i64, i64, String, String, i64, String, bool)>(
        "SELECT host.id, profile.name, host.table_name, host.row_revision,
                nav.id, nav.display_name, nav.physical_name, link.column_id, col.display_name,
                host.id = link.linked_table_id AND col.table_definition_id = link.source_table_id
                  AND nav.scope_schema_id IS NOT DISTINCT FROM
                      CASE WHEN host.is_global AND NOT child.is_global THEN child.schema_id END
         FROM table_definition_links link
         JOIN table_definition_columns col ON col.id = link.column_id
         JOIN table_definitions child ON child.id = link.source_table_id
         JOIN table_definition_columns nav ON nav.child_link_column_id = link.column_id
         JOIN table_definitions host ON host.id = nav.table_definition_id
         JOIN schemas profile ON profile.id = host.schema_id
         WHERE link.source_table_id = $1 OR col.table_definition_id = $1
         ORDER BY host.id, nav.id",
    ).bind(source).fetch_all(&mut **tx).await.map_err(crate::error::database)?;
    for (host, profile, table, revision, column, name, physical, link, link_name, valid) in rows {
        let proven = valid && physical == crate::table_definition::child_references::physical_name(link);
        if proven && removing.contains(&host) {
            continue;
        }
        let navigation = TableDeletionNavigation {
            table_definition_id: host,
            profile_name: profile,
            table_name: table,
            table_revision: revision,
            column_id: column,
            column_name: name,
            link_table_definition_id: source,
            link_column_id: link,
            link_column_name: link_name,
        };
        if !proven || navigation_in_use(tx, &navigation, &physical).await? {
            let mut item = blocker(BlockerKind::Module);
            item.message = crate::i18n::text_args(
                "server-table-deletion-navigation",
                &[("table", navigation.table_name), ("column", navigation.column_name)],
            );
            plan.blockers.push(item);
        } else {
            plan.removed_navigations.push(navigation);
        }
    }
    Ok(())
}

async fn navigation_in_use(
    tx: &mut Transaction<'_, Postgres>,
    navigation: &TableDeletionNavigation,
    physical: &str,
) -> Result<bool, Status> {
    use std::collections::HashSet;
    let host = navigation.table_definition_id;
    let column = navigation.column_id;
    // Include installed modules and composite foreign keys. A cascading FK on a
    // consumer must never silently erase configuration on a surviving table.
    let references = sqlx::query_as::<_, (String, String)>(
        "SELECT DISTINCT fk.conrelid::regclass::text, quote_ident(source.attname)
         FROM pg_constraint fk
         JOIN pg_attribute target ON target.attrelid = fk.confrelid AND target.attname = 'id'
         JOIN pg_attribute source ON source.attrelid = fk.conrelid
           AND source.attnum = fk.conkey[array_position(fk.confkey, target.attnum)]
         WHERE fk.contype = 'f' AND fk.confrelid = 'table_definition_columns'::regclass",
    ).fetch_all(&mut **tx).await.map_err(crate::error::database)?;
    let mut used = String::from(
        "SELECT EXISTS (SELECT 1 FROM table_validation_rules WHERE table_def_id = $2 AND data_key = $3)
             OR EXISTS (SELECT 1 FROM table_definitions WHERE id = $2 AND ($3 = ANY(row_display_columns)
                        OR $3 = ANY(module_row_display_columns_override)))
             OR EXISTS (SELECT 1 FROM table_scripts WHERE table_definitions_id = $2 AND target_column = $3)
             OR EXISTS (SELECT 1 FROM table_definition_columns WHERE table_definition_id = $2 AND generated_from_physical_column = $3)",
    );
    for (table, field) in references {
        used.push_str(&format!(" OR EXISTS (SELECT 1 FROM {table} WHERE {field} = $1)"));
    }
    if sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(used))
        .bind(column).bind(host).bind(physical).fetch_one(&mut **tx).await.map_err(crate::error::database)?
    {
        return Ok(true);
    }
    let qr = crate::table_definition::qr_input_config::load_table_qr_input_config(&mut **tx, host).await?;
    if qr.field_mappings.iter().any(|mapping| mapping.column_name == physical)
        || crate::table_definition::ui_helper::column_in_use(tx, host, physical).await?
    {
        return Ok(true);
    }
    let guards: Result<(), Status> = async {
        super::put_table_definition::reject_managed_or_scripted_columns(tx, host, &HashSet::from([column])).await?;
        crate::table_definition::lifecycle_policy::guard_column_removal(tx, host, &[physical.to_owned()]).await?;
        crate::table_interaction::repo::guard_or_cascade_column_removal(
            tx, host, &navigation.table_name, &HashSet::from([navigation.column_name.as_str()]), false,
        ).await?;
        crate::documents::lifecycle::guard_column_removal(tx, host, &[physical]).await
    }.await;
    match guards {
        Ok(()) => Ok(false),
        Err(error) if error.code() == tonic::Code::FailedPrecondition => Ok(true),
        Err(error) => Err(error),
    }
}

/// Hold surviving tables and their navigation identities through the final plan
/// and cleanup. Table and column locks also serialize new FK-backed consumers.
pub(crate) async fn lock_navigation_targets(
    tx: &mut Transaction<'_, Postgres>,
    removing: &[i64],
) -> Result<(), Status> {
    let targets = sqlx::query_scalar::<_, i64>(
        "SELECT host.id FROM table_definitions host WHERE NOT (host.id = ANY($1))
           AND EXISTS (SELECT 1 FROM table_definition_links link
                       WHERE link.source_table_id = ANY($1) AND link.linked_table_id = host.id)
         ORDER BY host.id FOR UPDATE",
    ).bind(removing).fetch_all(&mut **tx).await.map_err(crate::error::database)?;
    if targets.is_empty() {
        return Ok(());
    }
    sqlx::query(
        "SELECT nav.id FROM table_definition_columns nav
         JOIN table_definition_links link ON link.column_id = nav.child_link_column_id
         JOIN table_definition_columns col ON col.id = link.column_id
         WHERE link.source_table_id = ANY($1) AND nav.table_definition_id = ANY($2)
         ORDER BY nav.id FOR UPDATE OF nav, link, col",
    ).bind(removing).bind(&targets).execute(&mut **tx).await.map_err(crate::error::database)?;
    sqlx::query("LOCK TABLE table_scripts, table_interactions, table_validation_rules IN SHARE ROW EXCLUSIVE MODE")
        .execute(&mut **tx).await.map_err(crate::error::database)?;
    Ok(())
}

/// Only configuration that belongs entirely to the removed definitions can
/// leave before its link, target and optional date references are deleted.
pub(crate) async fn remove_internal_postings(
    tx: &mut Transaction<'_, Postgres>,
    removing: &[i64],
) -> Result<(), Status> {
    sqlx::query(
        "DELETE FROM table_definition_ledger_postings p USING table_definition_columns source
         WHERE source.id = p.source_column_id AND source.table_definition_id = ANY($1)
           AND NOT EXISTS (
               SELECT 1 FROM table_definition_columns member
               WHERE member.id IN (p.link_column_id, p.target_column_id, p.date_column_id)
                 AND NOT (member.table_definition_id = ANY($1))
           )",
    ).bind(removing).execute(&mut **tx).await.map_err(crate::error::database)?;
    Ok(())
}

/// Remove just the proven virtual references, then invalidate each surviving
/// host's catalog revision once. Its physical columns and records stay intact.
pub(crate) async fn remove_navigations(
    tx: &mut Transaction<'_, Postgres>,
    navigations: &[TableDeletionNavigation],
) -> Result<(), Status> {
    if navigations.is_empty() {
        return Ok(());
    }
    for nav in navigations {
        let deleted = sqlx::query(
            "DELETE FROM table_definition_columns nav USING table_definition_links link
             WHERE nav.id = $1 AND nav.table_definition_id = $2 AND nav.child_link_column_id = $3
               AND link.column_id = nav.child_link_column_id AND link.linked_table_id = $2
               AND link.source_table_id = $4",
        ).bind(nav.column_id).bind(nav.table_definition_id).bind(nav.link_column_id)
            .bind(nav.link_table_definition_id).execute(&mut **tx).await.map_err(crate::error::database)?;
        if deleted.rows_affected() != 1 {
            return Err(crate::i18n::status_args(tonic::Code::FailedPrecondition,
                "server-table-deletion-stale", &[("table", nav.table_name.clone())]));
        }
    }
    let hosts = navigations.iter().map(|nav| nav.table_definition_id).collect::<Vec<_>>();
    sqlx::query("UPDATE table_definitions SET row_revision = row_revision + 1 WHERE id = ANY($1)")
        .bind(hosts).execute(&mut **tx).await.map_err(crate::error::database)?;
    Ok(())
}
