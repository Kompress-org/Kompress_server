use super::*;
use crate::catalog::shared::table_source::{self, quote};
use crate::tables_data::row_locks;
use Role::*;
use common::iso_money::{IsoMoney, require_iso_currency_code};
use common::proto::kompress::table_definition::LinkMode;
use configuration::{Family, Fields};
use rust_decimal::Decimal;
use sqlx::AssertSqlSafe;
use std::collections::{BTreeSet, VecDeque};
use uuid::Uuid;
use vat_calculation::{Line, VatCategory, calculate};

#[derive(Clone, Copy, PartialEq)]
enum Purpose {
    Write,
    Issue,
}

fn missing(id: i64, field: &str) -> Status {
    crate::i18n::status_args(
        Code::FailedPrecondition,
        "server-vat-incomplete",
        &[("line", id.to_string()), ("field", field.into())],
    )
}

#[derive(sqlx::FromRow)]
struct Input {
    id: i64,
    amount: Option<Decimal>,
    rate: Option<Decimal>,
    category: Option<String>,
}

async fn calculate_document(
    tx: Tx<'_, '_>,
    family: &Family,
    fields: &Fields,
    id: i64,
    purpose: Purpose,
    actor: Option<Uuid>,
) -> Result<(), Status> {
    let header = table_source::load(&mut **tx, family.header).await?;
    // Use a separate statement after the lock so the sum sees the previous writer's commit.
    let locked: Option<i64> = sqlx::query_scalar(AssertSqlSafe(format!(
        "SELECT id FROM {} WHERE id = $1 AND NOT deleted FOR NO KEY UPDATE",
        header.physical_relation()
    )))
    .bind(id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(internal)?;
    if locked.is_none() {
        return Ok(());
    }
    let currency = if family.fixed_currency.is_some() {
        "NULL::text".into()
    } else {
        fields.sql(Currency)
    };
    let (date, code): (Option<jiff_sqlx::Date>, Option<String>) =
        sqlx::query_as(AssertSqlSafe(format!(
            "SELECT {}, {currency} FROM {} WHERE id = $1",
            fields.sql(Date),
            header.read_sql()
        )))
        .bind(id)
        .fetch_one(&mut **tx)
        .await
        .map_err(internal)?;
    let code = family.fixed_currency.as_ref().or(code.as_ref());
    let currency = code
        .map(|c| {
            require_iso_currency_code(c)
                .map_err(|_| crate::i18n::status(Code::InvalidArgument, "server-vat-currency"))
        })
        .transpose()?;
    let table = table_source::load(&mut **tx, family.lines)
        .await?
        .read_sql();
    let inputs: Vec<Input> = sqlx::query_as(AssertSqlSafe(format!(
        "SELECT id, {} AS amount, {} AS rate, {} AS category
         FROM {table} WHERE {} = $1 AND NOT deleted ORDER BY id",
        fields.sql(Amount),
        fields.sql(Rate),
        fields.sql(Category),
        fields.sql(Owner)
    )))
    .bind(id)
    .fetch_all(&mut **tx)
    .await
    .map_err(internal)?;
    let mut lines = Vec::new();
    let mut reasons = projection::Reasons::new();
    let mut incomplete = None;
    for input in inputs {
        let Some(code) = input.category.as_deref().filter(|s| !s.trim().is_empty()) else {
            incomplete.get_or_insert_with(|| missing(input.id, &fields.display[&Category]));
            continue;
        };
        let category = VatCategory::parse(code).ok_or_else(|| {
            crate::i18n::status_args(
                Code::InvalidArgument,
                "server-vat-category",
                &[("category", code.into())],
            )
        })?;
        if input.rate.is_none() && category != VatCategory::OutsideScope {
            incomplete.get_or_insert_with(|| missing(input.id, &fields.display[&Rate]));
            continue;
        }
        if !category.accepts_rate(input.rate) {
            return Err(crate::i18n::status_args(
                Code::InvalidArgument,
                "server-vat-pair",
                &[("line", input.id.to_string()), ("category", code.into())],
            ));
        }
        if let Some(day) = date {
            let key = (category, input.rate);
            if let std::collections::btree_map::Entry::Vacant(slot) = reasons.entry(key) {
                slot.insert(
                    rates::valid(tx, family, fields, day.to_jiff(), category, input.rate).await?,
                );
            }
        }
        let Some(value) = input.amount else {
            incomplete.get_or_insert_with(|| missing(input.id, &fields.display[&Amount]));
            continue;
        };
        if let Some(currency) = currency {
            lines.push(Line {
                net: IsoMoney::from_decimal(value, currency),
                category,
                rate: input.rate,
            });
        }
    }
    let summary = match (incomplete, date, currency) {
        (None, Some(_), Some(currency)) => Some(
            calculate(currency, lines)
                .map_err(|_| crate::i18n::status(Code::InvalidArgument, "server-vat-amount"))?,
        ),
        (error, _, _) if purpose == Purpose::Issue => {
            return Err(error.unwrap_or_else(|| {
                crate::i18n::status(Code::FailedPrecondition, "server-vat-header")
            }));
        }
        _ => None,
    };
    if purpose == Purpose::Issue {
        return Ok(());
    }
    projection::save(
        tx,
        family,
        fields,
        &header,
        id,
        summary.as_ref(),
        reasons,
        actor,
    )
    .await
}

pub(super) async fn check_issue(
    tx: Tx<'_, '_>,
    schema: i64,
    header: i64,
    id: i64,
) -> Result<(), Status> {
    for family in configuration::all(tx, schema).await? {
        if family.header == header {
            let fields = family.fields(tx).await?;
            calculate_document(tx, &family, &fields, id, Purpose::Issue, None).await?;
        }
    }
    Ok(())
}

pub(super) async fn initialize(
    tx: Tx<'_, '_>,
    profile: &str,
    family: &Family,
    actor: Option<Uuid>,
) -> Result<(), Status> {
    let source = table_source::load(&mut **tx, family.header).await?;
    let fields = family.fields(tx).await?;
    let ids: Vec<i64> = sqlx::query_scalar(AssertSqlSafe(format!(
        "SELECT id FROM {} WHERE NOT deleted ORDER BY id",
        source.physical_relation()
    )))
    .fetch_all(&mut **tx)
    .await
    .map_err(internal)?;
    for id in ids {
        calculate_document(tx, family, &fields, id, Purpose::Write, actor).await?;
        refresh_draft(tx, profile, family.header, id, actor).await?;
    }
    Ok(())
}

async fn refresh_draft(
    tx: Tx<'_, '_>,
    profile: &str,
    table: i64,
    id: i64,
    actor: Option<Uuid>,
) -> Result<(), Status> {
    let modules = crate::capabilities::for_profile_on(tx, profile).await?;
    if !modules.contains("documents_typst") && !modules.contains("documents_text") {
        return Ok(());
    }
    let source = table_source::load(&mut **tx, table).await?;
    let qualified = source.read_sql();
    crate::documents::autogenerate::row_written(
        tx,
        &RowContext {
            table: TableContext {
                is_global: false,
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
        },
    )
    .await
}

// Walk only live links on paths from the configured inputs to this source.
// TableSource evaluates suspended and copied projections at their pinned version.
async fn affected(
    tx: Tx<'_, '_>,
    family: &Family,
    table: i64,
    row: i64,
) -> Result<BTreeSet<(i64, i64)>, Status> {
    let mut seen = BTreeSet::new();
    let mut queue = VecDeque::from([(table, row)]);
    while let Some((table, row)) = queue.pop_front() {
        if !seen.insert((table, row)) {
            continue;
        }
        let links: Vec<(i64, String)> = sqlx::query_as(
            "WITH RECURSIVE inputs(id) AS (
                 SELECT unnest($1::bigint[])
                 UNION
                 SELECT l.linked_table_id FROM inputs i JOIN table_definition_links l ON l.source_table_id = i.id WHERE l.mode = $2
             )
             SELECT l.source_table_id, c.physical_name FROM table_definition_links l
             JOIN inputs i ON i.id = l.source_table_id JOIN table_definition_columns c ON c.id = l.column_id
             WHERE l.linked_table_id = $3 AND l.mode = $2
               AND l.column_id NOT IN (SELECT column_id FROM vat_columns WHERE header = $4 AND role = $5)",
        )
        .bind(&[family.header, family.lines][..])
        .bind(LinkMode::Lookup as i16)
        .bind(table)
        .bind(family.header)
        .bind(Owner as i32)
        .fetch_all(&mut **tx)
        .await
        .map_err(internal)?;
        for (next, column) in links {
            let source = table_source::load(&mut **tx, next).await?;
            let ids: Vec<i64> = sqlx::query_scalar(AssertSqlSafe(format!(
                "SELECT id FROM {} WHERE {} = $1 AND NOT deleted ORDER BY id",
                source.read_sql(),
                quote(&column)
            )))
            .bind(row)
            .fetch_all(&mut **tx)
            .await
            .map_err(internal)?;
            queue.extend(ids.into_iter().map(|id| (next, id)));
        }
    }
    seen.retain(|(table, _)| *table == family.header || *table == family.lines);
    Ok(seen)
}

pub(super) async fn written(tx: Tx<'_, '_>, context: &RowContext<'_, ()>) -> Result<(), Status> {
    written_in(
        tx,
        context,
        context.table.schema_id,
        context.table.profile_name,
    )
    .await
}

pub(super) async fn written_in(
    tx: Tx<'_, '_>,
    context: &RowContext<'_, ()>,
    schema: i64,
    profile: &str,
) -> Result<(), Status> {
    let Some(row) = context.record_id else {
        return Ok(());
    };
    let table = context.table.table_definition_id;
    for family in configuration::all(tx, schema).await? {
        if table == family.rates || table == family.summary {
            continue;
        }
        let direct = table == family.header || table == family.lines;
        let touched = if direct {
            BTreeSet::from([(table, row)])
        } else {
            affected(tx, &family, table, row).await?
        };
        if touched.is_empty() {
            continue;
        }
        let fields = family.fields(tx).await?;
        // An unrelated edit must not re-price a document after its rate list changed.
        if direct
            && context.mutation == RowMutation::Update
            && let (Some(changes), Some(before)) = (context.changes, context.previous)
        {
            let inputs: &[Role] = if table == family.lines {
                &[Owner, Amount, Rate, Category]
            } else {
                &[Date, Currency]
            };
            let relevant = changes.iter().any(|(key, value)| {
                let old = before.get(key);
                old.is_none_or(|v| !v.same_value(value))
                    && (value.link_id().is_some()
                        || old.and_then(|v| v.link_id()).is_some()
                        || inputs
                            .iter()
                            .any(|role| fields.physical.get(role) == Some(key)))
            });
            if !relevant {
                continue;
            }
        }
        let mut roots = BTreeSet::new();
        if table == family.lines {
            if let Some(previous) = context
                .previous
                .and_then(|r| r.get(&fields.physical[&Owner]))
                .and_then(row_locks::linked_row_id)
            {
                roots.insert(previous);
            }
        }
        if !direct || (context.mutation == RowMutation::Update && context.changes.is_none()) {
            crate::ledgers::refresh::recompute_scripts(tx, profile, &touched).await?
        }
        for (target, id) in touched {
            if target == family.header {
                roots.insert(id);
            } else {
                let source = table_source::load(&mut **tx, target).await?;
                let parent: Option<i64> = sqlx::query_scalar(AssertSqlSafe(format!(
                    "SELECT {} FROM {} WHERE id = $1",
                    fields.sql(Owner),
                    source.read_sql()
                )))
                .bind(id)
                .fetch_one(&mut **tx)
                .await
                .map_err(internal)?;
                if let Some(parent) = parent {
                    roots.insert(parent);
                }
            }
        }
        for root in roots {
            calculate_document(tx, &family, &fields, root, Purpose::Write, context.actor_id)
                .await?;
            if table != family.header || context.changes.is_none() {
                refresh_draft(tx, profile, family.header, root, context.actor_id).await?;
            }
        }
    }
    Ok(())
}
