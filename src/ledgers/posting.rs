//! Ledger postings: a column that posts its value, on every save and with no
//! script, into ledger columns of the rows its table's links point at. One
//! column may post into several ledgers, each link and target pair once.
//!
//! The source column's type decides the ledger. A number or money adds to a
//! quantity ledger when positive and subtracts when negative, a Boolean sets
//! a Boolean ledger, and text pushes an enum ledger option dated by another
//! column of the row. An empty value or an empty link posts nothing. Each save
//! hands the value to the same reconciliation scripts use, so an unchanged
//! value changes nothing and a changed one replaces what the row posted.

use std::collections::{BTreeSet, HashMap, HashSet};

use common::alias::canonical_alias;
use common::blueprint::LedgerPostingDirection;
use common::field_type::FieldType;
use common::proto::kompress::table_definition::LedgerPostingDefinition;
use common::steel::ScriptValue;
use sqlx::{Postgres, Row, Transaction};
use tonic::{Code, Status};

use super::{ContributionOrigin, TouchedTarget};
use crate::capabilities::LedgerPostingContract;
use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::column_mapping::load_table_column_mappings;
use crate::catalog::shared::row_data::{PhysicalRow, read_stored_row, stored_row_select};
use crate::catalog::shared::table_source::TableSource;
use crate::steel::builtins::functions::{
    BooleanLedgerEffect, EnumLedgerEffect, QuantityLedgerEffect, QuantityLedgerOperation,
    ScriptLedgerAmount, ScriptLedgerEffects,
};
use crate::table_definition::models::{ColumnDeclaration, has_boolean_ledger, is_ledger_backed};

/// The ledger a source column's values go to, decided by its type.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PostingKind {
    Quantity,
    Boolean,
    Enum,
}

impl PostingKind {
    fn of(field_type: &FieldType) -> Option<Self> {
        match field_type {
            FieldType::Int | FieldType::BigInt | FieldType::Numeric | FieldType::Money => {
                Some(Self::Quantity)
            }
            FieldType::Boolean => Some(Self::Boolean),
            FieldType::Text => Some(Self::Enum),
            _ => None,
        }
    }
}

/// What a request asks for, naming columns as the request does.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct DeclaredPosting {
    source_column: String,
    source_type: FieldType,
    kind: PostingKind,
    direction: LedgerPostingDirection,
    definition: LedgerPostingDefinition,
}

/// Reads the postings a request declares.
pub(crate) fn declared(
    columns: &[ColumnDeclaration],
    global: bool,
) -> Result<Vec<DeclaredPosting>, Status> {
    let pair = |posting: &LedgerPostingDefinition| {
        (canonical_alias(&posting.link_column), canonical_alias(&posting.target_column))
    };
    let mut declared = Vec::new();
    for column in columns {
        for (index, definition) in column.ledger_postings.iter().enumerate() {
            // A ledger column is filled by its ledger, so it has no value of
            // its own to post.
            let kind = PostingKind::of(&column.field_type)
                .filter(|_| !is_ledger_backed(column))
                .ok_or_else(|| status("server-ledger-posting-source", [column.name.clone()]))?;
            if global {
                return Err(status("server-ledger-posting-global", [column.name.clone()]));
            }
            if column.ledger_postings[..index].iter().any(|earlier| pair(earlier) == pair(definition)) {
                return Err(status(
                    "server-ledger-posting-duplicate",
                    [column.name.clone(), definition.link_column.clone(), definition.target_column.clone()],
                ));
            }
            let direction = LedgerPostingDirection::from_proto(definition.direction)
                .map_err(|_| status("server-ledger-posting-direction", [column.name.clone()]))?;
            if kind != PostingKind::Quantity && direction != LedgerPostingDirection::Add {
                return Err(status("server-ledger-posting-no-direction", [column.name.clone()]));
            }
            declared.push(DeclaredPosting {
                source_column: column.name.clone(),
                source_type: column.field_type.clone(),
                kind,
                direction,
                definition: definition.clone(),
            });
        }
    }
    Ok(declared)
}

/// Validates and records the declared postings, once the table's columns and
/// links exist. `columns` are the table's columns.
pub(crate) async fn record_declared(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
    declared: &[DeclaredPosting],
    columns: &[ColumnDeclaration],
) -> Result<(), Status> {
    for posting in declared {
        let source = &posting.source_column;
        let definition = &posting.definition;
        let source_row = sqlx::query!(
            "SELECT id, currency, currency_column, currency_fill, currency_source_link, currency_source_column
             FROM table_definition_columns
             WHERE table_definition_id = $1 AND child_link_column_id IS NULL AND canonical_display_name = $2",
            table_definition_id,
            canonical_alias(source),
        )
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        let source_id = source_row.id;
        let source_currency = source_row.currency;
        let source_row_currency = crate::column_types::row_currency::decode(
            source_row.currency_column,
            source_row.currency_fill,
            source_row.currency_source_link,
            source_row.currency_source_column,
        )
        .map_err(crate::error::internal)?;

        let link = sqlx::query!(
            "SELECT link.column_id, link.linked_table_id
             FROM table_definition_links link
             JOIN table_definition_columns link_column ON link_column.id = link.column_id
             WHERE link.source_table_id = $1 AND link_column.canonical_display_name = $2",
            table_definition_id,
            canonical_alias(&definition.link_column),
        )
        .fetch_optional(&mut **tx)
        .await
        .map_err(crate::error::internal)?
        .ok_or_else(|| {
            status(
                "server-ledger-posting-link",
                [source.clone(), definition.link_column.clone()],
            )
        })?;

        let target_error = |table: String| {
            status(
                "server-ledger-posting-target",
                [source.clone(), definition.target_column.clone(), table],
            )
        };
        let target_table = sqlx::query!(
            "SELECT table_name, columns FROM table_definitions WHERE id = $1 AND deleted = FALSE",
            link.linked_table_id,
        )
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        let target_column =
            sqlx::query!(
                "SELECT id, display_name, currency FROM table_definition_columns
                 WHERE table_definition_id = $1 AND child_link_column_id IS NULL AND canonical_display_name = $2",
                link.linked_table_id,
                canonical_alias(&definition.target_column),
            )
            .fetch_optional(&mut **tx)
            .await
            .map_err(crate::error::internal)?
            .ok_or_else(|| target_error(target_table.table_name.clone()))?;
        let target_columns = crate::table_script::validation::read_columns(target_table.columns)?;
        let target = target_columns
            .iter()
            .find(|column| column.name == target_column.display_name)
            .filter(|column| is_ledger_backed(column))
            .ok_or_else(|| target_error(target_table.table_name.clone()))?;
        if !fits(
            posting,
            source_currency.as_deref(),
            &source_row_currency,
            target,
            target_column.currency.as_deref(),
        ) {
            return Err(status(
                "server-ledger-posting-mismatch",
                [source.clone(), target_column.display_name],
            ));
        }

        if definition.same_currency_source {
            let from = source_row_currency.amount_source().ok_or_else(group_error)?;
            let mappings = load_table_column_mappings(&mut **tx, link.linked_table_id, &[])
                .await.map_err(crate::error::internal)?;
            let to = mappings.iter().find(|c| c.id == target_column.id)
                .and_then(|c| c.row_currency.amount_source()).ok_or_else(group_error)?;
            if from.source_column != to.source_column
                || crate::column_types::row_currency::linked_table_of(&mut **tx, table_definition_id, &from.link_column).await?
                    != crate::column_types::row_currency::linked_table_of(&mut **tx, link.linked_table_id, &to.link_column).await?
            {
                return Err(group_error());
            }
        }
        let date_id = if posting.kind == PostingKind::Enum {
            let date = definition.date_column.as_str();
            let usable = columns.iter().any(|column| {
                canonical_alias(&column.name) == canonical_alias(date)
                    && column.field_type == FieldType::Date
                    && column.required
            });
            if !usable {
                return Err(status(
                    "server-ledger-posting-date",
                    [source.clone(), date.to_string()],
                ));
            }
            Some(
                sqlx::query_scalar!(
                    "SELECT id FROM table_definition_columns
                     WHERE table_definition_id = $1 AND child_link_column_id IS NULL AND canonical_display_name = $2",
                    table_definition_id,
                    canonical_alias(date),
                )
                .fetch_one(&mut **tx)
                .await
                .map_err(crate::error::internal)?,
            )
        } else if !definition.date_column.trim().is_empty() {
            return Err(status("server-ledger-posting-no-date", [source.clone()]));
        } else {
            None
        };

        sqlx::query!(
            "INSERT INTO table_definition_ledger_postings
                 (source_column_id, link_column_id, target_column_id, date_column_id, direction, same_currency_source)
             VALUES ($1, $2, $3, $4, $5, $6)",
            source_id,
            link.column_id,
            target_column.id,
            date_id,
            posting.direction.as_str(),
            definition.same_currency_source,
        )
        .execute(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
    }
    Ok(())
}

/// Whether the source column's values can go to the target ledger column.
/// Integers post to integer or decimal quantities, decimals only to decimal
/// ones, and money to money in the same currency. A money column whose
/// currency is kept per row has none here; each save checks the row's.
fn fits(
    posting: &DeclaredPosting,
    source_currency: Option<&str>,
    source_row_currency: &common::row_currency::RowCurrency,
    target: &ColumnDeclaration,
    target_currency: Option<&str>,
) -> bool {
    let source = &posting.source_type;
    match posting.kind {
        PostingKind::Quantity if target.quantity_ledger => match &target.field_type {
            target if target.is_integer() => source.is_integer(),
            FieldType::Numeric => source.is_integer() || *source == FieldType::Numeric,
            FieldType::Money => {
                source.is_money()
                    && (source_row_currency.is_row_money() || target_currency.is_none() || source_currency == target_currency)
            }
            _ => false,
        },
        PostingKind::Boolean => {
            target.field_type == FieldType::Boolean && has_boolean_ledger(target)
        }
        PostingKind::Enum => target.field_type.enum_ledger_options().is_some(),
        PostingKind::Quantity => false,
    }
}

/// Copies the postings of copied tables onto their copies, whose physical
/// names are the same. `tables` pairs each original table with its copy. The
/// target is found through the copied link, by name, because the copy may
/// link to a table the target profile already had.
pub(crate) async fn copy_tables(
    tx: &mut Transaction<'_, Postgres>,
    tables: &[(i64, i64)],
) -> Result<(), Status> {
    let (originals, copies): (Vec<i64>, Vec<i64>) = tables.iter().copied().unzip();
    sqlx::query!(
        "INSERT INTO table_definition_ledger_postings
             (source_column_id, link_column_id, target_column_id, date_column_id, direction, same_currency_source)
         SELECT copy_source.id, copy_link.id, copy_target.id, copy_date.id, posting.direction, posting.same_currency_source
         FROM table_definition_ledger_postings posting
         JOIN table_definition_columns source ON source.id = posting.source_column_id
         JOIN table_definition_columns link ON link.id = posting.link_column_id
         JOIN table_definition_columns target ON target.id = posting.target_column_id
         LEFT JOIN table_definition_columns date_column ON date_column.id = posting.date_column_id
         JOIN UNNEST($1::BIGINT[], $2::BIGINT[]) AS copied (original, copy)
           ON copied.original = source.table_definition_id
         JOIN table_definition_columns copy_source
           ON copy_source.table_definition_id = copied.copy AND copy_source.physical_name = source.physical_name
         JOIN table_definition_columns copy_link
           ON copy_link.table_definition_id = copied.copy AND copy_link.physical_name = link.physical_name
         JOIN table_definition_links copy_link_target ON copy_link_target.column_id = copy_link.id
         JOIN table_definition_columns copy_target
           ON copy_target.table_definition_id = copy_link_target.linked_table_id
          AND copy_target.canonical_display_name = target.canonical_display_name
         LEFT JOIN table_definition_columns copy_date
           ON copy_date.table_definition_id = copied.copy AND copy_date.physical_name = date_column.physical_name",
        originals.as_slice(),
        copies.as_slice(),
    )
    .execute(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    Ok(())
}

/// Refuses removing a column a posting needs, on either side of it.
pub(crate) async fn guard_column_removal(
    tx: &mut Transaction<'_, Postgres>,
    remove_ids: &[i64],
) -> Result<(), Status> {
    let used = sqlx::query_scalar!(
        "SELECT removed.display_name
         FROM table_definition_ledger_postings posting
         JOIN table_definition_columns removed
           ON removed.id IN (posting.source_column_id, posting.link_column_id,
                             posting.target_column_id, posting.date_column_id)
         WHERE removed.id = ANY($1)
         LIMIT 1",
        remove_ids,
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    match used {
        Some(column) => Err(crate::i18n::status_args(
            Code::FailedPrecondition,
            "server-ledger-posting-removal",
            &[("v0", column)],
        )),
        None => Ok(()),
    }
}

/// The postings of the given tables as a client declares them, by table id
/// and source column display name.
pub(crate) async fn details(
    executor: impl sqlx::PgExecutor<'_>,
    table_ids: &[i64],
) -> Result<HashMap<(i64, String), Vec<LedgerPostingDefinition>>, Status> {
    let rows = sqlx::query!(
        r#"SELECT source.table_definition_id, source.display_name AS source_column, link.display_name AS link_column,
                target.display_name AS target_column, date_column.display_name AS "date_column?", posting.direction, posting.same_currency_source
         FROM table_definition_ledger_postings posting
         JOIN table_definition_columns source ON source.id = posting.source_column_id
         JOIN table_definition_columns link ON link.id = posting.link_column_id
         JOIN table_definition_columns target ON target.id = posting.target_column_id
         LEFT JOIN table_definition_columns date_column ON date_column.id = posting.date_column_id
         WHERE source.table_definition_id = ANY($1)
         ORDER BY link.display_name, target.display_name"#,
        table_ids,
    )
    .fetch_all(executor)
    .await
    .map_err(crate::error::internal)?;
    let mut postings = HashMap::<_, Vec<_>>::new();
    for row in rows {
        let direction = LedgerPostingDirection::parse_str(&row.direction)
            .map_err(crate::error::internal)?
            .to_proto();
        postings.entry((row.table_definition_id, row.source_column)).or_default().push(LedgerPostingDefinition {
            link_column: row.link_column,
            target_column: row.target_column,
            date_column: row.date_column.unwrap_or_default(),
            same_currency_source: row.same_currency_source,
            direction,
        });
    }
    Ok(postings)
}

/// The postings of a table as a blueprint declares them: each column in its
/// own table's display names, the target in the linked table's.
pub(crate) async fn export(
    tx: &mut Transaction<'_, Postgres>,
    table_definition_id: i64,
) -> Result<Vec<LedgerPostingContract>, Status> {
    let rows = sqlx::query!(
        r#"SELECT source.display_name AS source_column, link.display_name AS link_column, target.display_name AS target_column,
                date_column.display_name AS "date_column?", posting.direction, posting.same_currency_source
         FROM table_definition_ledger_postings posting
         JOIN table_definition_columns source ON source.id = posting.source_column_id
         JOIN table_definition_columns link ON link.id = posting.link_column_id
         JOIN table_definition_columns target ON target.id = posting.target_column_id
         LEFT JOIN table_definition_columns date_column ON date_column.id = posting.date_column_id
         WHERE source.table_definition_id = $1
         ORDER BY source.ordinal, link.ordinal, target.ordinal"#,
        table_definition_id,
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    rows.into_iter()
        .map(|row| {
            Ok(LedgerPostingContract {
                same_currency_source: row.same_currency_source,
                source_column: row.source_column,
                link_column: row.link_column,
                target_column: row.target_column,
                date_column: row.date_column,
                direction: LedgerPostingDirection::parse_str(&row.direction)
                    .map_err(crate::error::internal)?,
            })
        })
        .collect()
}

/// One posting of a table, with its columns named physically.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct LedgerPosting {
    pub(crate) origin: ContributionOrigin,
    kind: PostingKind,
    direction: LedgerPostingDirection,
    pub(crate) source: String,
    source_type: FieldType,
    pub(crate) link: String,
    pub(crate) target_table: i64,
    pub(crate) target: String,
    date: Option<String>,
    shared_parent: Option<(String, String)>,
}

impl LedgerPosting {
    /// The columns of the posting row it reads.
    pub(crate) fn row_columns(&self) -> impl Iterator<Item = &str> {
        [Some(&self.source), Some(&self.link), self.date.as_ref(), self.shared_parent.as_ref().map(|(link, _)| link)]
            .into_iter()
            .flatten()
            .map(String::as_str)
    }
}

/// The postings of a table. Most tables have none.
pub(crate) async fn load(
    executor: impl sqlx::PgExecutor<'_>,
    table_definition_id: i64,
) -> Result<Vec<LedgerPosting>, Status> {
    let rows = sqlx::query!(
        r#"SELECT source.id, source.physical_name AS source, source.field_type, link.physical_name AS link,
                target.table_definition_id AS target_table, target.physical_name AS target,
                date_column.physical_name AS "date?", posting.direction, posting.same_currency_source,
                source.currency_source_link AS "source_parent?", target.currency_source_link AS "target_parent?"
         FROM table_definition_ledger_postings posting
         JOIN table_definition_columns source ON source.id = posting.source_column_id
         JOIN table_definition_columns link ON link.id = posting.link_column_id
         JOIN table_definition_columns target ON target.id = posting.target_column_id
         LEFT JOIN table_definition_columns date_column ON date_column.id = posting.date_column_id
         WHERE source.table_definition_id = $1
         ORDER BY source.ordinal, source.id, link.physical_name, target.physical_name"#,
        table_definition_id,
    )
    .fetch_all(executor)
    .await
    .map_err(crate::error::internal)?;
    rows.into_iter()
        .map(|row| {
            let source_type = FieldType::parse(&row.field_type).map_err(crate::error::internal)?;
            let kind = PostingKind::of(&source_type)
                .ok_or_else(|| crate::error::internal("A ledger posting has a source it cannot post"))?;
            let direction =
                LedgerPostingDirection::parse_str(&row.direction).map_err(crate::error::internal)?;
            Ok(LedgerPosting {
                shared_parent: if row.same_currency_source {
                    Some(row.source_parent.zip(row.target_parent).ok_or_else(group_error)?)
                } else {
                    None
                },
                origin: ContributionOrigin::Posting(row.id),
                kind,
                direction,
                source: row.source,
                source_type,
                link: row.link,
                target_table: row.target_table,
                target: row.target,
                date: row.date,
            })
        })
        .collect()
}

/// Posts a saved row's values. `row` holds the whole row as saved, by
/// physical column. A column's postings share one origin, so they are
/// reconciled together: separately, each would replace the others' effects.
/// `load` keeps them next to each other.
pub(crate) async fn reconcile(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    table_definition_id: i64,
    row_id: i64,
    row_revision: i64,
    row: &PhysicalRow<Cell>,
    postings: &[LedgerPosting],
    touched: &mut BTreeSet<TouchedTarget>,
) -> Result<(), Status> {
    for column_postings in postings.chunk_by(|left, right| left.origin == right.origin) {
        let (origin, kind) = (column_postings[0].origin, column_postings[0].kind);
        reconcile_column(
            tx,
            profile_name,
            table_definition_id,
            row_id,
            row_revision,
            row,
            origin,
            kind,
            column_postings,
            touched,
        )
        .await?;
    }
    Ok(())
}

/// The same effects drive both the duplicate review and actual reconciliation.
pub(crate) fn effects(row: &PhysicalRow<Cell>, postings: &[LedgerPosting]) -> Result<ScriptLedgerEffects, Status> {
    let mut effects = ScriptLedgerEffects::default();
    for posting in postings {
        if row.get(&posting.link).is_none_or(Cell::is_empty) {
            continue;
        }
        let Some(cell) = row.get(&posting.source) else { continue };
        let value = cell.script_value(Some(&posting.source_type))?;
        match (posting.kind, value) {
            (PostingKind::Quantity, value) => effects.quantity.extend(quantity_effect(posting, value)),
            (PostingKind::Boolean, ScriptValue::Boolean(value)) => {
                effects.boolean.push(BooleanLedgerEffect {
                    target_table: posting.link.clone(),
                    target_column: posting.target.clone(),
                    value,
                });
            }
            (PostingKind::Enum, ScriptValue::Text(option)) if !option.is_empty() => {
                effects.enumeration.push(EnumLedgerEffect {
                    target_table: posting.link.clone(),
                    target_column: posting.target.clone(),
                    date: push_date(posting, row)?,
                    option,
                });
            }
            _ => {}
        }
    }
    Ok(effects)
}

fn group_error() -> Status {
    crate::i18n::status(Code::FailedPrecondition, "server-ledger-group")
}

/// The intermediate row may not move away from its lines. This includes
/// draft lines whose empty or zero amount has no contribution yet.
pub(crate) async fn guard_group_move(
    tx: &mut Transaction<'_, Postgres>, table: i64, row: i64, parent: &str,
) -> Result<(), Status> {
    let links: Vec<(i64, String)> = sqlx::query_as(
        "SELECT DISTINCT link.table_definition_id, link.physical_name
         FROM table_definition_ledger_postings p
         JOIN table_definition_columns link ON link.id = p.link_column_id
         JOIN table_definition_columns target ON target.id = p.target_column_id
         WHERE p.same_currency_source AND target.table_definition_id = $1 AND target.currency_source_link = $2",
    ).bind(table).bind(parent).fetch_all(&mut **tx).await.map_err(crate::error::internal)?;
    for (source, link) in links {
        let relation = crate::catalog::shared::table_source::load(&mut **tx, source).await?;
        let sql = format!("SELECT EXISTS (SELECT 1 FROM {} WHERE {} = $1 AND NOT deleted)",
            relation.read_sql(), crate::catalog::shared::schema_qualifier::quote_identifier(&link));
        if sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(sql)).bind(row)
            .fetch_one(&mut **tx).await.map_err(crate::error::internal)? {
            return Err(group_error());
        }
    }
    Ok(())
}

async fn reconcile_column(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    table_definition_id: i64,
    row_id: i64,
    row_revision: i64,
    row: &PhysicalRow<Cell>,
    origin: ContributionOrigin,
    kind: PostingKind,
    postings: &[LedgerPosting],
    touched: &mut BTreeSet<TouchedTarget>,
) -> Result<(), Status> {
    for posting in postings {
        let Some((source, target)) = &posting.shared_parent else { continue };
        let Some(id) = row.get(&posting.link).and_then(Cell::link_id) else { continue };
        let owner = row.get(source).and_then(Cell::link_id).ok_or_else(group_error)?;
        let relation = crate::catalog::shared::table_source::load(&mut **tx, posting.target_table).await?;
        let sql = format!("SELECT {} FROM {} WHERE id = $1 AND NOT deleted AND ({}) FOR KEY SHARE",
            crate::catalog::shared::schema_qualifier::quote_identifier(target),
            relation.physical_relation(), relation.scope_predicate());
        let target_owner = sqlx::query_scalar::<_, Option<i64>>(sqlx::AssertSqlSafe(sql))
            .bind(id).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?.flatten();
        if target_owner != Some(owner) { return Err(group_error()) }
    }
    let effects = effects(row, postings)?;
    match kind {
        PostingKind::Quantity => {
            super::numeric::reconcile_effects(
                tx,
                profile_name,
                table_definition_id,
                row_id,
                row_revision,
                origin,
                row,
                &effects.quantity,
                touched,
            )
            .await?;
        }
        PostingKind::Boolean => {
            super::boolean::reconcile_effects(
                tx,
                profile_name,
                table_definition_id,
                row_id,
                origin,
                row,
                &effects.boolean,
                touched,
            )
            .await?;
        }
        PostingKind::Enum => {
            super::enumeration::reconcile_effects(
                tx,
                profile_name,
                table_definition_id,
                row_id,
                origin,
                row,
                &effects.enumeration,
                touched,
            )
            .await?;
        }
    }
    Ok(())
}

/// Posts every non-deleted row of the table again under the column's current
/// postings. Returns how many rows it posted.
pub(crate) async fn repost_column(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    table_definition_id: i64,
    source: &TableSource,
    source_column_id: i64,
) -> Result<i64, Status> {
    let origin = ContributionOrigin::Posting(source_column_id);
    let mut column_mappings = load_table_column_mappings(&mut **tx, table_definition_id, &[])
        .await
        .map_err(crate::error::internal)?;
    let source_column = column_mappings
        .iter()
        .find(|column| column.id == source_column_id)
        .ok_or_else(|| crate::error::internal("Ledger posting source column is missing"))?;
    let kind = PostingKind::of(&source_column.field_type);
    let mut postings = load(&mut **tx, table_definition_id).await?;
    postings.retain(|posting| posting.origin == origin);

    let mut required_columns = HashSet::from(["id".to_owned(), "row_revision".to_owned()]);
    for posting in &postings {
        required_columns.extend(posting.row_columns().map(str::to_owned));
    }
    column_mappings.retain(|mapping| required_columns.contains(&mapping.physical_name));
    let logical_types = column_mappings
        .iter()
        .map(|column| (column.physical_name.clone(), column.field_type.clone()))
        .collect();
    let columns_clause = stored_row_select(
        &mut **tx,
        table_definition_id,
        &required_columns,
        &logical_types,
        &column_mappings,
        "current_source.",
    )
    .await?;
    // Lock the physical rows first, then read through `read_sql()` so postings
    // referencing virtual `linked_value` columns (such as projected links) resolve.
    let physical = source.physical_relation();
    let scope = source.scope_predicate();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT 1 FROM {physical} WHERE deleted = FALSE AND {scope} ORDER BY id FOR UPDATE",
    )))
    .execute(&mut **tx)
    .await
    .map_err(crate::error::internal)?;

    let read_source = source.read_sql();
    let select_sql = format!(
        "SELECT {columns_clause} FROM {read_source} current_source
         WHERE deleted = FALSE ORDER BY id",
    );
    let rows = sqlx::query(sqlx::AssertSqlSafe(select_sql))
        .fetch_all(&mut **tx)
        .await
        .map_err(crate::error::internal)?;

    let mut reposted_rows = 0;
    let mut touched = BTreeSet::new();
    for stored_row in rows {
        let row = read_stored_row(&stored_row, &required_columns, &logical_types, &column_mappings)?;
        // Only types accepted by declared can have contributions to reconcile.
        if let Some(kind) = kind {
            let row_id = stored_row.try_get("id").map_err(crate::error::internal)?;
            let row_revision = stored_row.try_get("row_revision").map_err(crate::error::internal)?;
            reconcile_column(
                tx,
                profile_name,
                table_definition_id,
                row_id,
                row_revision,
                &row,
                origin,
                kind,
                &postings,
                &mut touched,
            )
            .await?;
        }
        reposted_rows += 1;
    }
    Ok(reposted_rows)
}

/// A non-zero amount as the quantity effect a script would ask for. `Add`
/// adds `x` (positive adds, negative subtracts); `Subtract` flips the sign
/// and adds `-x` (positive subtracts, negative adds).
fn quantity_effect(posting: &LedgerPosting, value: ScriptValue) -> Option<QuantityLedgerEffect> {
    let (mut negative, amount) = match value {
        ScriptValue::Decimal(amount) if !amount.is_zero() => (
            amount.is_sign_negative(),
            ScriptLedgerAmount::Quantity(amount.abs()),
        ),
        ScriptValue::Money(money) if !money.is_zero() => (
            money.is_negative(),
            ScriptLedgerAmount::Money(if money.is_negative() { -money } else { money }),
        ),
        _ => return None,
    };
    if posting.direction == LedgerPostingDirection::Subtract {
        negative = !negative;
    }
    Some(QuantityLedgerEffect {
        operation: if negative {
            QuantityLedgerOperation::Subtract
        } else {
            QuantityLedgerOperation::Add
        },
        target_table: posting.link.clone(),
        target_column: posting.target.clone(),
        amount,
    })
}

/// The date an enum push carries, read from the row's date column.
fn push_date(posting: &LedgerPosting, row: &PhysicalRow<Cell>) -> Result<jiff::civil::Date, Status> {
    let date = posting
        .date
        .as_ref()
        .ok_or_else(|| crate::error::internal("An enum ledger posting has no date column"))?;
    match row.get(date).map(|cell| cell.script_value(Some(&FieldType::Date))).transpose()? {
        Some(ScriptValue::Text(text)) if !text.is_empty() => {
            text.parse().map_err(crate::error::internal)
        }
        _ => Err(crate::i18n::status(
            Code::InvalidArgument,
            "server-ledger-posting-push-date",
        )),
    }
}

fn status<const N: usize>(key: &'static str, values: [String; N]) -> Status {
    let args = values
        .into_iter()
        .enumerate()
        .map(|(index, value)| (["v0", "v1", "v2"][index], value))
        .collect::<Vec<_>>();
    crate::i18n::status_args(Code::InvalidArgument, key, &args)
}
