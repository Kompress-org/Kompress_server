//! A rule belongs to an enabled template in one profile, independent of layout revisions.
use super::repo::{DocumentDataSnapshotRow, ProfileContext};
use crate::catalog::shared::table_source::{load, quote};
use crate::error::database;
use crate::tables_data::{
    operations::{row_batch::TransactionScope, row_lifecycle},
    row_locks::{self, RowLockLevel, RowLockSpec},
};
use common::field_type::FieldType;
use common::proto::kompress::{common::{CellValue, CellWrite, cell_value}, document_data::IssueClosure, tables_data::PutTableDataRequest};
use sqlx::{PgConnection, PgPool, Postgres, Transaction};
use tonic::{Code, Status};
use uuid::Uuid;

pub(super) fn invalid() -> Status {
    crate::i18n::status(Code::FailedPrecondition, "server-document-rule-invalid")
}

pub(super) fn closed() -> Status {
    crate::i18n::status(Code::FailedPrecondition, "server-document-closed")
}

pub(crate) async fn reserved_postings(
    db: &mut PgConnection,
    schema: i64,
) -> Result<Vec<(i64, String)>, Status> {
    sqlx::query_as(
        "SELECT DISTINCT r.posting_column_id, r.final_state
         FROM doc_issue_rules r JOIN active_templates a ON a.id = r.enabled_id
         WHERE a.schema_id = $1",
    ).bind(schema).fetch_all(db).await.map_err(database)
}

/// Read the stored option, including calculated or imported writes. Neither a public
/// alias nor an ordinary save of the same column grants permission to finish a record.
pub(crate) async fn guard_posting(
    db: &mut PgConnection,
    context: &crate::capabilities::contracts::RowContext<'_, ()>,
) -> Result<(), Status> {
    let Some(row) = context.record_id else { return Ok(()) };
    let table = context.table.table_definition_id;
    let rules = sqlx::query_as::<_, (i64, i64, String, String, String)>(
        "SELECT DISTINCT a.root_table_definition_id, src.id, src.physical_name, link.physical_name, r.final_state
         FROM doc_issue_rules r JOIN active_templates a ON a.id = r.enabled_id
         JOIN table_definition_columns src ON src.id = r.posting_column_id
         JOIN table_definition_columns link ON link.id = r.link_column_id
         WHERE a.schema_id = $1 AND src.table_definition_id = $2",
    ).bind(context.table.schema_id).bind(table).fetch_all(&mut *db).await.map_err(database)?;
    if rules.is_empty() {
        return Ok(());
    }
    let writer = load(&mut *db, table).await?;
    for (root, column, name, link, value) in rules {
        let sql = format!(
            "SELECT {} FROM {} WHERE id = $1 AND {} = $2 AND NOT deleted",
            quote(&link), writer.read_sql(), quote(&name),
        );
        let Some(record) = sqlx::query_scalar::<_, Option<i64>>(sqlx::AssertSqlSafe(sql))
            .bind(row).bind(&value).fetch_optional(&mut *db).await.map_err(database)?
        else { continue };
        let posting = row_lifecycle::FinalPosting {
            root: (root, record.ok_or_else(invalid)?), writer: (table, row), column, value,
        };
        if !row_lifecycle::FINAL_POSTING.try_with(|allowed| allowed == &posting).unwrap_or(false)
            && !row_lifecycle::ACCEPTED_POSTINGS.try_with(|allowed| allowed.contains(&posting)).unwrap_or(false)
        {
            return Err(crate::i18n::status_args(Code::FailedPrecondition, "server-document-reserved", &[
                ("table", context.table.table_name.to_owned()),
            ]));
        }
    }
    Ok(())
}

// Keep column identities in storage. Only public names cross the blueprint and UI boundaries.
pub(super) async fn read(
    db: &mut PgConnection,
    schema: i64,
    template: i64,
) -> Result<Option<IssueClosure>, Status> {
    let rule = sqlx::query_as::<_, (String, String, String, String, String, String)>(
        "SELECT state.display_name, r.when_state, writer.table_name, link.display_name, src.display_name, r.final_state
         FROM active_templates a JOIN doc_issue_rules r ON r.enabled_id = a.id
         JOIN table_definition_columns state ON state.id = r.state_column_id
         JOIN table_definition_columns link ON link.id = r.link_column_id
         JOIN table_definition_columns src ON src.id = r.posting_column_id
         JOIN table_definitions writer ON writer.id = src.table_definition_id
         WHERE a.schema_id = $1 AND a.template_id = $2",
    ).bind(schema).bind(template).fetch_optional(db).await.map_err(database)?;
    Ok(rule.map(|(state_column, when_state, posting_table, link_column, posting_column, final_state)| IssueClosure {
        state_column, when_state, posting_table, link_column, posting_column, final_state,
    }))
}

#[derive(sqlx::FromRow)]
struct Posting {
    enabled_id: i64,
    root_id: i64,
    writer_id: i64,
    state_id: i64,
    source_id: i64,
    link_id: i64,
    state_name: String,
    link_name: String,
    state_type: String,
    writer_columns: serde_json::Value,
    date_column: String,
    date_name: String,
    source_name: String,
    public_value: String,
    manual: bool,
}

async fn resolve(
    db: &mut PgConnection,
    schema: i64,
    template: i64,
    rule: &IssueClosure,
) -> Result<Posting, Status> {
    let row = sqlx::query_as::<_, Posting>(
        "SELECT a.id AS enabled_id, a.root_table_definition_id AS root_id, writer.id AS writer_id,
                state.id AS state_id, src.id AS source_id, link.id AS link_id,
                state.physical_name AS state_name, link.physical_name AS link_name,
                state.field_type AS state_type, writer.columns AS writer_columns, day.display_name AS date_column,
                day.physical_name AS date_name, src.physical_name AS source_name,
                COALESCE(alias.display_alias, $7) AS public_value,
                EXISTS (SELECT 1 FROM table_scripts s WHERE s.table_definitions_id = writer.id
                        AND s.target_column = src.physical_name AND s.enforcement = $8) AS manual
         FROM active_templates a
         JOIN table_definitions root ON root.id = a.root_table_definition_id AND root.schema_id = a.schema_id
         JOIN table_definition_columns state ON state.table_definition_id = a.root_table_definition_id
         JOIN table_definition_ledger_postings p ON p.target_column_id = state.id
         JOIN table_definition_columns src ON src.id = p.source_column_id
         JOIN table_definition_columns link ON link.id = p.link_column_id
         JOIN table_definition_columns day ON day.id = p.date_column_id
         JOIN table_definitions writer ON writer.id = src.table_definition_id AND writer.schema_id = a.schema_id
         LEFT JOIN column_option_value_aliases alias ON alias.column_id = src.id AND alias.canonical_value = $7
         WHERE a.schema_id = $1 AND a.template_id = $2 AND NOT writer.deleted
           AND state.display_name = $3 AND writer.table_name = $4 AND link.display_name = $5 AND src.display_name = $6
           AND NOT EXISTS (SELECT 1 FROM table_definition_ledger_postings other
                           WHERE other.source_column_id = src.id
                             AND (other.target_column_id <> state.id OR other.link_column_id <> link.id))
         FOR SHARE OF a, p, writer, src, link, state, day",
    ).bind(schema).bind(template).bind(&rule.state_column).bind(&rule.posting_table)
        .bind(&rule.link_column).bind(&rule.posting_column).bind(&rule.final_state)
        .bind(common::blueprint::ScriptEnforcement::Overridable.as_db())
        .fetch_optional(db).await.map_err(database)?.ok_or_else(|| {
            crate::i18n::status_args(Code::FailedPrecondition, "server-document-missing-writer", &[
                ("table", rule.posting_table.clone()), ("column", rule.posting_column.clone()),
                ("link", rule.link_column.clone()), ("state", rule.state_column.clone()),
            ])
        })?;
    let writer = crate::table_script::validation::read_columns(row.writer_columns.clone())?;
    if !writer.iter().any(|column| column.name == rule.link_column && column.unique) {
        return Err(crate::i18n::status_args(Code::FailedPrecondition, "server-document-unique-link", &[
            ("table", rule.posting_table.clone()), ("link", rule.link_column.clone()),
        ]));
    }
    let field = FieldType::parse(&row.state_type).map_err(|_| invalid())?;
    let options = field.enum_ledger_options().ok_or_else(invalid)?;
    if options.position(&rule.when_state).is_none() || options.is_final(&rule.when_state)
        || !options.is_final(&rule.final_state)
    {
        return Err(invalid());
    }
    Ok(row)
}

pub(super) async fn set(
    db: &mut PgConnection,
    schema: i64,
    template: i64,
    rule: Option<&IssueClosure>,
) -> Result<(), Status> {
    let Some(rule) = rule else {
        sqlx::query(
            "DELETE FROM doc_issue_rules r USING active_templates a
             WHERE a.id = r.enabled_id AND a.schema_id = $1 AND a.template_id = $2",
        ).bind(schema).bind(template).execute(db).await.map_err(database)?;
        return Ok(());
    };
    let p = resolve(db, schema, template, rule).await?;
    sqlx::query(
        "INSERT INTO doc_issue_rules (enabled_id, state_column_id, link_column_id, posting_column_id, when_state, final_state)
         VALUES ($1, $2, $3, $4, $5, $6)
         ON CONFLICT (enabled_id) DO UPDATE SET state_column_id = EXCLUDED.state_column_id,
             link_column_id = EXCLUDED.link_column_id, posting_column_id = EXCLUDED.posting_column_id,
             when_state = EXCLUDED.when_state, final_state = EXCLUDED.final_state",
    ).bind(p.enabled_id).bind(p.state_id).bind(p.link_id).bind(p.source_id)
        .bind(&rule.when_state).bind(&rule.final_state).execute(db).await.map_err(database)?;
    Ok(())
}

pub(super) struct Closure {
    pub rule: IssueClosure,
    posting: Posting,
    record: i64,
}

async fn state(db: &mut PgConnection, p: &Posting, record: i64) -> Result<String, Status> {
    let source = load(&mut *db, p.root_id).await?;
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT {} FROM {} WHERE id = $1 AND NOT deleted", quote(&p.state_name), source.read_sql()
    ))).bind(record).fetch_optional(db).await.map_err(database)?.ok_or_else(invalid)
}

/// A missing record or an unresolved rule must not prevent reading a document.
pub(super) async fn preview(
    tx: &mut Transaction<'_, Postgres>,
    snapshot: &DocumentDataSnapshotRow,
) -> Option<IssueClosure> {
    action(tx, snapshot, false).await.ok().flatten().map(|action| action.rule)
}

/// Called for the warning and again under lock before preserving the reviewed sources.
pub(super) async fn action(
    tx: &mut Transaction<'_, Postgres>,
    draft: &DocumentDataSnapshotRow,
    issuing: bool,
) -> Result<Option<Closure>, Status> {
    let template: i64 = sqlx::query_scalar("SELECT template_id FROM doc_versions WHERE id = $1")
        .bind(draft.template_version_id).fetch_one(&mut **tx).await.map_err(database)?;
    let Some(rule) = read(tx, draft.schema_id, template).await? else {
        return Ok(None);
    };
    let root = draft.source_records.first().ok_or_else(invalid)?;
    let p = resolve(tx, draft.schema_id, template, &rule).await?;
    if root.table_def_id != p.root_id || root.profile_name != draft.profile_name {
        return Err(invalid());
    }
    if issuing {
        let source = load(&mut **tx, p.root_id).await?;
        super::autogenerate::lock_reviewed_source(tx, &source, root.record_id).await?;
    }
    let current = state(tx, &p, root.record_id).await?;
    // A previous paper issue owns its seal. After electronic acceptance a printed
    // page is still a copy, and a template without a rule never closes anything.
    if issuing && current == rule.final_state
        && row_locks::list_row_locks(tx, draft.schema_id, p.root_id, root.record_id)
            .await?.iter().any(|lock| lock.lock_level == RowLockLevel::Sealed
                && [super::DocumentFormat::PlainText, super::DocumentFormat::Typst]
                    .iter().any(|format| format.module_id() == lock.owner_module))
    {
        return Err(closed());
    }
    Ok((current == rule.when_state).then_some(Closure { rule, posting: p, record: root.record_id }))
}

impl Closure {
    pub async fn apply(
        self,
        tx: &mut Transaction<'_, Postgres>,
        pool: &PgPool,
        context: &ProfileContext,
        actor: Uuid,
        run: i64,
        at: jiff::Timestamp,
    ) -> Result<(), Status> {
        let p = self.posting;
        let writer = load(&mut **tx, p.writer_id).await?;
        let rows = sqlx::query_as::<_, (i64, i64)>(sqlx::AssertSqlSafe(format!(
            "SELECT id, row_revision FROM {} WHERE {} = $1 AND NOT deleted LIMIT 2 FOR UPDATE NOWAIT",
            writer.read_sql(), quote(&p.link_name),
        ))).bind(self.record).fetch_all(&mut **tx).await.map_err(super::autogenerate::lock_error)?;
        let &[(id, expected_revision)] = rows.as_slice() else {
            let key = if rows.is_empty() { "server-document-no-posting" } else { "server-document-many-postings" };
            return Err(crate::i18n::status_args(Code::FailedPrecondition, key, &[
                ("table", self.rule.posting_table), ("link", self.rule.link_column),
            ]));
        };
        let preferences = crate::tables_data::grpc::table_preferences_on(&mut **tx, actor).await?;
        let timezone = preferences.map(|pref| pref.timezone).unwrap_or_else(|| "UTC".into());
        let today = at.in_tz(&timezone).map_err(crate::error::internal)?.date();
        let value = CellValue { kind: Some(cell_value::Kind::Text(p.public_value.clone())) };
        let request = PutTableDataRequest {
            profile_name: context.profile_name.clone(),
            table_name: self.rule.posting_table,
            id,
            expected_revision,
            data: [
                (self.rule.posting_column, if p.manual { CellWrite::manual(value) } else { value.into() }),
                (p.date_column.clone(), CellValue { kind: Some(cell_value::Kind::Temporal(today.to_string())) }.into()),
            ].into(),
        };
        let permission = row_lifecycle::FinalPosting {
            root: (p.root_id, self.record), writer: (p.writer_id, id),
            column: p.source_id, value: self.rule.final_state.clone(),
        };
        let (indexer, _rx) = tokio::sync::mpsc::channel(1);
        let mut transaction = TransactionScope::Borrowed(tx);
        let write = transaction.nested(pool, &indexer, move |mut batch| Box::pin(async move {
            batch.update(request, actor, &timezone, None, false, &[]).await?;
            Ok((batch.finish_nested().await?, ()))
        }));
        row_lifecycle::FINAL_POSTING.scope(permission, write).await?;
        if state(tx, &p, self.record).await? != self.rule.final_state {
            return Err(invalid());
        }
        let owner = context.format.module_id();
        let reference = format!("{}:{run}", p.enabled_id);
        row_locks::acquire_row_lock(tx, &writer, writer.schema_id, p.writer_id, id, RowLockSpec {
            owner_module: owner.into(),
            owner_ref: reference.clone(),
            lock_level: RowLockLevel::Columns,
            locked_columns: vec![p.source_name, p.date_name],
            locked_by: Some(actor),
            reason: crate::i18n::text("server-record-closed"),
        }).await?;
        row_lifecycle::seal_after_posting(tx, p.root_id, self.record, owner, reference, actor).await
    }
}
