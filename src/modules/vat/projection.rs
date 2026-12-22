use super::*;
use crate::catalog::shared::{
    table_resolution::resolve_visible_table,
    table_source::{self, TableSource},
};
use crate::search::{SearchIndexOperation, enqueue_search_index_job};
use crate::tables_data::{
    operations::{link_positions, owned_history, put_table_data},
    row_locks::{self, RowMutationKind},
};
use Role::*;
use configuration::{Family, Fields};
use rust_decimal::Decimal;
use sqlx::AssertSqlSafe;
use std::collections::{BTreeMap, BTreeSet};
use uuid::Uuid;
use vat_calculation::{Summary, VatCategory};

pub(super) type Reasons = BTreeMap<(VatCategory, Option<Decimal>), Option<String>>;

async fn guard(
    tx: Tx<'_, '_>,
    source: &TableSource,
    table: i64,
    id: i64,
    columns: Vec<String>,
    kind: RowMutationKind,
    actor: Option<Uuid>,
) -> Result<(), Status> {
    row_locks::guard_row_mutation(tx, source.schema_id, table, id, &columns, kind).await?;
    owned_history::guard_projection(tx, table, id).await?;
    if let Some(actor) = actor {
        let target = resolve_visible_table(&mut **tx, &source.schema, &source.relation).await?;
        put_table_data::before_module_restore(
            tx,
            &target,
            source,
            id,
            columns.into_iter().collect(),
            actor,
        )
        .await?;
    }
    Ok(())
}

async fn index(
    tx: Tx<'_, '_>,
    source: &TableSource,
    id: i64,
    operation: SearchIndexOperation,
) -> Result<(), Status> {
    enqueue_search_index_job(tx, &source.schema, &source.relation, id, operation)
        .await
        .map_err(internal)
}

fn storage_error(error: sqlx::Error) -> Status {
    row_locks::immutability_status(&error).unwrap_or_else(|| internal(error))
}

#[derive(sqlx::FromRow)]
struct Stored {
    id: i64,
    category: Option<String>,
    rate: Option<Decimal>,
    base: Option<Decimal>,
    tax: Option<Decimal>,
    reason: Option<String>,
}

pub(super) async fn save(
    tx: Tx<'_, '_>,
    family: &Family,
    fields: &Fields,
    header: &TableSource,
    id: i64,
    summary: Option<&Summary>,
    reasons: Reasons,
    actor: Option<Uuid>,
) -> Result<(), Status> {
    let source = table_source::load(&mut **tx, family.summary).await?;
    let table = source.physical_relation();
    let [owner, category, rate, base, tax, reason] = [
        SummaryOwner,
        SummaryCategory,
        SummaryRate,
        Base,
        Vat,
        Reason,
    ]
    .map(|role| fields.sql(role));
    let mut existing:Vec<Stored>=sqlx::query_as(AssertSqlSafe(format!(
        "SELECT id, {category} AS category, {rate} AS rate, {base} AS base, {tax} AS tax, {reason} AS reason
         FROM {table} WHERE {owner} = $1 AND NOT deleted ORDER BY id FOR UPDATE")))
        .bind(id).fetch_all(&mut **tx).await.map_err(internal)?;
    let mut changed = BTreeSet::new();
    let mut modified = false;
    for group in summary.into_iter().flat_map(|s| &s.groups) {
        let key = (group.category, group.rate);
        let code = group.category.code();
        let exemption = reasons.get(&key).and_then(|v| v.as_deref());
        let target = if let Some(index) = existing
            .iter()
            .position(|row| row.category.as_deref() == Some(code) && row.rate == group.rate)
        {
            let row = existing.remove(index);
            if row.base.as_ref() == Some(group.base.amount())
                && row.tax.as_ref() == Some(group.vat.amount())
                && row.reason.as_deref() == exemption
            {
                continue;
            }
            guard(
                tx,
                &source,
                family.summary,
                row.id,
                [Base, Vat, Reason]
                    .map(|role| fields.physical[&role].clone())
                    .into(),
                RowMutationKind::Update,
                actor,
            )
            .await?;
            sqlx::query(AssertSqlSafe(format!(
                "UPDATE {table} SET {base} = $2, {tax} = $3, {reason} = $4 WHERE id = $1"
            )))
            .bind(row.id)
            .bind(*group.base.amount())
            .bind(*group.vat.amount())
            .bind(exemption)
            .execute(&mut **tx)
            .await
            .map_err(storage_error)?;
            row.id
        } else {
            let target:i64=sqlx::query_scalar(AssertSqlSafe(format!(
                "INSERT INTO {table} ({owner}, {category}, {rate}, {base}, {tax}, {reason}) VALUES ($1,$2,$3,$4,$5,$6) RETURNING id")))
                .bind(id).bind(code).bind(group.rate).bind(*group.base.amount()).bind(*group.vat.amount()).bind(exemption)
                .fetch_one(&mut **tx).await.map_err(storage_error)?;
            link_positions::after_write(tx, family.summary, &source, target, None).await?;
            target
        };
        index(tx, &source, target, SearchIndexOperation::Upsert).await?;
        modified = true;
        changed.insert((family.summary, target));
    }
    for row in existing {
        guard(
            tx,
            &source,
            family.summary,
            row.id,
            vec![],
            RowMutationKind::Delete,
            actor,
        )
        .await?;
        sqlx::query(AssertSqlSafe(format!(
            "UPDATE {table} SET deleted = TRUE WHERE id = $1"
        )))
        .bind(row.id)
        .execute(&mut **tx)
        .await
        .map_err(storage_error)?;
        index(tx, &source, row.id, SearchIndexOperation::Delete).await?;
        modified = true;
    }
    let table = header.physical_relation();
    let mut updates = Vec::new();
    let mut differences = Vec::new();
    let mut names = Vec::new();
    for (role, num) in [(Net, 2), (LineTotal, 2), (Tax, 3), (Gross, 4), (Payable, 4)] {
        if let Some(name) = fields.physical.get(&role) {
            let column = fields.sql(role);
            updates.push(format!("{column} = ${num}"));
            differences.push(format!("{column} IS DISTINCT FROM ${num}"));
            names.push(name.clone());
        }
    }
    let net = summary.map(|s| *s.net.amount());
    let vat = summary.map(|s| *s.vat.amount());
    let gross = summary.map(|s| *s.gross.amount());
    let different: bool = sqlx::query_scalar(AssertSqlSafe(format!(
        "SELECT {} FROM {table} WHERE id = $1",
        differences.join(" OR ")
    )))
    .bind(id)
    .bind(net)
    .bind(vat)
    .bind(gross)
    .fetch_one(&mut **tx)
    .await
    .map_err(internal)?;
    if different {
        guard(
            tx,
            header,
            family.header,
            id,
            names,
            RowMutationKind::Update,
            actor,
        )
        .await?;
        sqlx::query(AssertSqlSafe(format!(
            "UPDATE {table} SET {} WHERE id = $1",
            updates.join(", ")
        )))
        .bind(id)
        .bind(net)
        .bind(vat)
        .bind(gross)
        .execute(&mut **tx)
        .await
        .map_err(storage_error)?;
    } else if modified {
        row_locks::guard_row_mutation(
            tx,
            header.schema_id,
            family.header,
            id,
            &names,
            RowMutationKind::Update,
        )
        .await?;
        owned_history::guard_projection(tx, family.header, id).await?;
    }
    if modified || different {
        crate::ledgers::refresh::recompute_scripts(tx, &header.schema, &changed).await?;
        crate::ledgers::refresh::recompute_scripts(
            tx,
            &header.schema,
            &BTreeSet::from([(family.header, id)]),
        )
        .await?;
        index(tx, header, id, SearchIndexOperation::Upsert).await?;
    }
    Ok(())
}
