use crate::catalog::shared::table_resolution::ResolvedTable;
use crate::db::DatabaseContext;
use common::domain::{ReviewDigest, ReviewToken};
use common::proto::kompress::table_definition::{
    GetTableDeletionPlanRequest, TableDeletionBlocker, TableDeletionBlockerKind as BlockerKind,
    TableDeletionPlan, TableDeletionRemoval, TableDeletionRemovalKind as RemovalKind,
};
use sqlx::{Postgres, Transaction};
use tonic::Status;

/// What happens to the profile when the table is the last one in it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ProfileRemoval {
    Kept,
    WithLastTable,
}

impl ProfileRemoval {
    /// A profile goes only when the person may delete profiles and the table
    /// lives in a profile of its own. The area of the global tables belongs to
    /// every profile, so its last table never takes it.
    pub(crate) fn of(table: &ResolvedTable, allow_profile_deletion: bool) -> Self {
        use crate::catalog::shared::table_resolution::GLOBAL_SCHEMA_NAME;
        use super::post_table_definition::is_reserved_schema;

        let shared = table.is_global
            || table.schema_name.eq_ignore_ascii_case(GLOBAL_SCHEMA_NAME)
            || is_reserved_schema(&table.schema_name);
        if allow_profile_deletion && !shared { Self::WithLastTable } else { Self::Kept }
    }
}

pub async fn get_table_deletion_plan(
    db: &DatabaseContext,
    request: GetTableDeletionPlanRequest,
    allow_profile_deletion: bool,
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
    let plan = build(&mut tx, &resolved, ProfileRemoval::of(&resolved, allow_profile_deletion)).await?;
    tx.rollback().await.map_err(crate::error::internal)?;
    Ok(plan)
}

/// Keeps the table and everything that goes with it as it is until the
/// transaction ends. Editors lock the definition before they touch its scripts
/// or rules, and the same order here waits for them instead of deadlocking.
/// When the profile can go as well, no table joins it in the meantime.
///
/// Returns what the rest of the deletion may do with the profile. While the
/// profile has another table, it is not locked and it stays, also when that
/// table disappears before the plan is built again.
pub(crate) async fn lock(
    tx: &mut Transaction<'_, Postgres>,
    id: i64,
    removal: ProfileRemoval,
) -> Result<ProfileRemoval, Status> {
    sqlx::query("SELECT id FROM table_definitions WHERE id = $1 AND deleted = FALSE FOR UPDATE")
        .bind(id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(crate::error::internal)?
        .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-845b95976944"))?;
    for owned in [
        "SELECT id FROM table_scripts WHERE table_definitions_id = $1 ORDER BY id FOR UPDATE",
        "SELECT id FROM table_validation_rules WHERE table_def_id = $1 ORDER BY id FOR UPDATE",
        "SELECT schema_id FROM record_version_hooks WHERE table_id = $1 ORDER BY schema_id FOR UPDATE",
    ] {
        sqlx::query(owned).bind(id).execute(&mut **tx).await.map_err(crate::error::internal)?;
    }
    if removal == ProfileRemoval::Kept {
        return Ok(removal);
    }
    // A table that is being created holds its profile.
    let held = sqlx::query(
        "SELECT s.id FROM schemas s JOIN table_definitions d ON d.schema_id = s.id
         WHERE d.id = $1 AND NOT EXISTS (SELECT 1 FROM table_definitions other WHERE other.schema_id = s.id AND other.id <> d.id)
         FOR UPDATE OF s",
    ).bind(id).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
    Ok(if held.is_some() { ProfileRemoval::WithLastTable } else { ProfileRemoval::Kept })
}

/// What belongs to the table alone and is deleted with it.
struct Owned {
    parts: Vec<OwnedPart>,
    /// The version policy of each profile that uses the table. The plan only
    /// counts them, but they hold a script, so a change to one is reviewed too.
    version_policies: Vec<String>,
    /// The table is the last of its profile and the person may delete profiles,
    /// so the profile goes with it.
    deletes_profile: bool,
}

#[derive(sqlx::FromRow)]
struct OwnedPart {
    kind: i32,
    id: i64,
    column_id: Option<i64>,
    column: String,
    description: String,
    /// The whole script or rule. Its description can stay while it changes.
    content: String,
}

impl Owned {
    async fn load(
        tx: &mut Transaction<'_, Postgres>,
        id: i64,
        removal: ProfileRemoval,
    ) -> Result<Self, Status> {
        let parts = sqlx::query_as::<_, OwnedPart>(
            r#"SELECT kind, id, column_id, "column", description, content FROM (
                 SELECT 1 AS kind, s.id, c.id AS column_id, c.ordinal, COALESCE(c.display_name, s.target_column) AS "column",
                        COALESCE(s.description, '') AS description,
                        jsonb_build_array(s.target_column, s.target_column_type, s.script, s.description, s.display_equation, s.enforcement)::text AS content
                 FROM table_scripts s LEFT JOIN table_definition_columns c
                   ON c.table_definition_id = s.table_definitions_id AND c.physical_name = s.target_column
                 WHERE s.table_definitions_id = $1
                 UNION ALL
                 SELECT 2, r.id, c.id, c.ordinal, COALESCE(c.display_name, r.data_key), '',
                        jsonb_build_array(r.data_key, r.config, r.locked)::text
                 FROM table_validation_rules r LEFT JOIN table_definition_columns c
                   ON c.table_definition_id = r.table_def_id AND c.physical_name = r.data_key
                 WHERE r.table_def_id = $1
             ) owned ORDER BY ordinal, kind, id"#,
        )
        .bind(id)
        .fetch_all(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        let version_policies = sqlx::query_scalar(
            "SELECT jsonb_build_array(schema_id, revision, script, bindings, manual, buttons)::text
             FROM record_version_hooks WHERE table_id = $1 ORDER BY schema_id",
        )
        .bind(id)
        .fetch_all(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        let deletes_profile = removal == ProfileRemoval::WithLastTable && sqlx::query_scalar::<_, bool>(
            "SELECT NOT EXISTS (SELECT 1 FROM table_definitions other WHERE other.schema_id = d.schema_id AND other.id <> d.id)
             FROM table_definitions d WHERE id = $1",
        )
        .bind(id)
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        Ok(Self { parts, version_policies, deletes_profile })
    }

    /// Names one table in the state it was reviewed in. The table revision
    /// stands for its definition with links, postings, interactions and carry
    /// rules, the import revision for its columns and rules. Scripts and rules
    /// are counted in full as well, because they change without the first one.
    /// The profile counts only when it really goes: for somebody who may not
    /// delete profiles the other tables of the profile make no difference.
    /// Layouts people keep for themselves are left out, and so are blockers:
    /// the deletion checks those again on its own.
    async fn review_token(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        table: &ResolvedTable,
    ) -> Result<ReviewToken, Status> {
        let id = table.table_definition_id;
        let (table_revision, import_revision): (i64, i64) = sqlx::query_as(
            "SELECT row_revision, import_revision FROM table_definitions WHERE id = $1 AND deleted = FALSE",
        )
        .bind(id)
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        let mut review = ReviewDigest::new("delete-table");
        review.number(id).number(table_revision).number(import_revision).number(self.deletes_profile.into());
        review.number(self.parts.len() as i64);
        for part in &self.parts {
            review.number(part.kind.into()).number(part.id).number(part.column_id.unwrap_or_default());
            review.field(&part.column).field(&part.content);
        }
        review.number(self.version_policies.len() as i64);
        for policy in &self.version_policies {
            review.field(policy);
        }
        Ok(review.finish())
    }
}

/// The review token of the plan of one table, without its blockers.
pub(crate) async fn review_token(
    tx: &mut Transaction<'_, Postgres>,
    table: &ResolvedTable,
    removal: ProfileRemoval,
) -> Result<ReviewToken, Status> {
    Owned::load(tx, table.table_definition_id, removal).await?.review_token(tx, table).await
}

pub(crate) async fn build(
    tx: &mut Transaction<'_, Postgres>,
    table: &ResolvedTable,
    removal: ProfileRemoval,
) -> Result<TableDeletionPlan, Status> {
    let id = table.table_definition_id;
    let owned = Owned::load(tx, id, removal).await?;
    let mut plan = TableDeletionPlan {
        table_id: id,
        review_token: owned.review_token(tx, table).await?.into(),
        deletes_profile: owned.deletes_profile,
        version_policy_count: u32::try_from(owned.version_policies.len()).map_err(crate::error::internal)?,
        ..Default::default()
    };
    for part in owned.parts {
        let kind = RemovalKind::try_from(part.kind).map_err(crate::error::internal)?;
        plan.removals.push(TableDeletionRemoval {
            kind: kind as i32,
            column: part.column,
            description: part.description,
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
    let history: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM record_versions WHERE member_tables @> ARRAY[$1::bigint])",
    )
    .bind(id)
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

#[cfg(test)]
mod tests {
    use super::*;

    fn table(schema_name: &str, is_global: bool) -> ResolvedTable {
        ResolvedTable {
            schema_id: 1, schema_name: schema_name.into(), table_definition_id: 2, table_name: "goods".into(), is_global,
        }
    }

    #[test]
    fn only_a_profile_of_its_own_can_go_with_its_last_table() {
        assert_eq!(ProfileRemoval::of(&table("firma", false), true), ProfileRemoval::WithLastTable);
        assert_eq!(ProfileRemoval::of(&table("firma", false), false), ProfileRemoval::Kept);
        for shared in [table("global", true), table("global", false), table("firma", true), table("public", false), table("pg_temp", false)] {
            assert_eq!(ProfileRemoval::of(&shared, true), ProfileRemoval::Kept, "{}", shared.schema_name);
        }
    }
}
