//! Stores a document's totals and summary rows, and carries a change on to what reads them.
use super::*;
use crate::catalog::shared::{
    cell::Cell,
    column_mapping::{TableColumnMapping, load_table_column_mappings},
    row_data::{PhysicalRow, read_stored_row, stored_row_select},
    table_resolution::resolve_visible_table,
    table_source::TableSource,
};
use crate::search::{SearchIndexOperation, enqueue_search_index_job};
use crate::tables_data::{
    audit_events::{RowAuditEventKind, RowAuditEventSpec, record_row_audit_event},
    operations::{link_positions, owned_history, put_table_data},
    row_locks::{self, RowMutationKind},
};
use Role::*;
use calculate::Calculator;
use common::iso_money::IsoMoney;
use rust_decimal::Decimal;
use sqlx::AssertSqlSafe;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use uuid::Uuid;
use vat_calculation::{Group, Summary, VatCategory};

pub(super) struct Totals {
    pub summary: Summary,
    /// Absent when the rates table was not consulted.
    pub reasons: BTreeMap<(VatCategory, Option<Decimal>), rates::ReasonFields>,
}
impl Totals {
    fn amount(&self, role: Role) -> &IsoMoney {
        match role {
            Net | LineTotal => &self.summary.net,
            Tax => &self.summary.vat,
            _ => &self.summary.gross,
        }
    }
    fn reason(&self, group: &Group) -> Option<&rates::ReasonFields> {
        self.reasons.get(&(group.category, group.rate))
    }
}

#[derive(sqlx::FromRow)]
struct Row {
    id: i64,
    category: Option<String>,
    rate: Option<Decimal>,
    base: Option<Decimal>,
    tax: Option<Decimal>,
    reason: Option<String>,
    reason_code: Option<String>,
}
impl Row {
    fn is(&self, group: &Group) -> bool {
        self.category.as_deref() == Some(group.category.code()) && self.rate == group.rate
    }
}

/// What a document has now, calculated or typed by hand.
pub(super) struct Stored {
    rows: Vec<Row>,
    totals: Vec<(Role, Option<Decimal>)>,
    has_reason: bool,
    has_code: bool,
}

#[derive(Default)]
struct Difference<'a> {
    changed: Vec<(i64, &'a Group)>,
    added: Vec<&'a Group>,
    removed: Vec<i64>,
    totals: bool,
}

impl Stored {
    fn difference<'a>(&self, totals: Option<&'a Totals>) -> Difference<'a> {
        let mut difference = Difference {
            totals: self.totals.iter().any(|(role, old)| *old != totals.map(|t| *t.amount(*role).amount())),
            ..Default::default()
        };
        let mut left = self.rows.iter().collect::<Vec<_>>();
        for totals in totals {
            for group in &totals.summary.groups {
                let Some(index) = left.iter().position(|row| row.is(group)) else {
                    difference.added.push(group);
                    continue;
                };
                let row = left.remove(index);
                let same = row.base.as_ref() == Some(group.base.amount())
                    && row.tax.as_ref() == Some(group.vat.amount())
                    && totals.reason(group).is_none_or(|reason| {
                        (!self.has_reason || row.reason == reason.text) && (!self.has_code || row.reason_code == reason.code)
                    });
                if !same {
                    difference.changed.push((row.id, group));
                }
            }
        }
        difference.removed = left.into_iter().map(|row| row.id).collect();
        difference
    }

    pub fn matches(&self, totals: Option<&Totals>) -> bool {
        self.difference(totals).is_empty()
    }

    /// Whether saving these totals would lose a value that is stored now.
    pub fn loses(&self, totals: Option<&Totals>) -> bool {
        fn lost<T: PartialEq>(old: &Option<T>, new: Option<&T>) -> bool {
            old.is_some() && old.as_ref() != new
        }
        let difference = self.difference(totals);
        !difference.removed.is_empty()
            || self.totals.iter().any(|(role, old)| lost(old, totals.map(|t| t.amount(*role).amount())))
            || difference.changed.iter().any(|(id, group)| {
                let reason = totals.and_then(|t| t.reason(group));
                self.rows.iter().filter(|row| row.id == *id).any(|row| {
                    lost(&row.base, Some(group.base.amount()))
                        || lost(&row.tax, Some(group.vat.amount()))
                        || (self.has_reason && lost(&row.reason, reason.and_then(|r| r.text.as_ref())))
                        || (self.has_code && lost(&row.reason_code, reason.and_then(|r| r.code.as_ref())))
                })
            })
    }
}
impl Difference<'_> {
    fn is_empty(&self) -> bool {
        !self.totals && self.changed.is_empty() && self.added.is_empty() && self.removed.is_empty()
    }
}

pub(super) async fn stored(tx: Tx<'_, '_>, document: &Calculator, id: i64) -> Result<Stored, Status> {
    let fields = &document.fields;
    let optional = |role| if fields.physical.contains_key(&role) { fields.sql(role) } else { "NULL::text".into() };
    let rows = sqlx::query_as(AssertSqlSafe(format!(
        "SELECT id, {} AS category, {} AS rate, {} AS base, {} AS tax, {} AS reason, {} AS reason_code
         FROM {} WHERE {} = $1 AND NOT deleted ORDER BY id FOR UPDATE",
        fields.sql(SummaryCategory),
        fields.sql(SummaryRate),
        fields.sql(Base),
        fields.sql(Vat),
        optional(Reason),
        optional(ReasonCode),
        document.summary.physical_relation(),
        fields.sql(SummaryOwner)
    )))
    .bind(id)
    .fetch_all(&mut **tx)
    .await
    .map_err(internal)?;
    let roles = TOTALS.into_iter().filter(|role| fields.physical.contains_key(role)).collect::<Vec<_>>();
    let values: Vec<Option<Decimal>> = sqlx::query_scalar(AssertSqlSafe(format!(
        "SELECT ARRAY[{}]::numeric[] FROM {} WHERE id = $1",
        roles.iter().map(|role| fields.sql(*role)).collect::<Vec<_>>().join(", "),
        document.header.physical_relation()
    )))
    .bind(id)
    .fetch_one(&mut **tx)
    .await
    .map_err(internal)?;
    Ok(Stored {
        rows,
        totals: roles.into_iter().zip(values).collect(),
        has_reason: fields.physical.contains_key(&Reason),
        has_code: fields.physical.contains_key(&ReasonCode),
    })
}

/// Reads whole rows of one table the way the row writer does.
struct Reader<'a> {
    source: &'a TableSource,
    columns: Vec<TableColumnMapping>,
    types: HashMap<String, FieldType>,
    names: HashSet<String>,
    select: String,
}
impl<'a> Reader<'a> {
    async fn new(tx: Tx<'_, '_>, source: &'a TableSource, table: i64) -> Result<Self, Status> {
        let columns = load_table_column_mappings(&mut **tx, table, &[]).await.map_err(internal)?;
        let types = columns.iter().map(|c| (c.physical_name.clone(), c.field_type.clone())).collect::<HashMap<_, _>>();
        let mut names = types.keys().cloned().collect::<HashSet<_>>();
        names.extend(["id", "deleted", "row_revision"].map(str::to_owned));
        let (select, _) = stored_row_select(&mut **tx, table, &names, &types, &columns, "current_source.").await?;
        Ok(Self { source, columns, types, names, select })
    }
    async fn read(&self, tx: Tx<'_, '_>, id: i64) -> Result<(PhysicalRow<Cell>, i64), Status> {
        let row = sqlx::query(AssertSqlSafe(format!(
            "SELECT {} FROM {} current_source WHERE id = $1",
            self.select,
            self.source.read_sql()
        )))
        .bind(id)
        .fetch_one(&mut **tx)
        .await
        .map_err(internal)?;
        let values = read_stored_row(&row, &self.names, &self.types, &self.columns)?;
        let revision = match values.get("row_revision") {
            Some(Cell::Integer(revision)) => *revision,
            _ => return Err(internal("Row without a revision")),
        };
        Ok((values, revision))
    }
}

/// Refuses a protected row and saves the version that is about to change.
async fn prepare(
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
    let target = resolve_visible_table(&mut **tx, &source.schema, &source.relation).await?;
    let actor = actor.unwrap_or_else(Uuid::nil);
    put_table_data::before_module_restore(tx, &target, source, id, columns.into_iter().collect(), actor).await
}

fn storage_error(error: sqlx::Error) -> Status {
    row_locks::immutability_status(&error).unwrap_or_else(|| internal(error))
}

async fn index(tx: Tx<'_, '_>, source: &TableSource, id: i64, operation: SearchIndexOperation) -> Result<(), Status> {
    enqueue_search_index_job(tx, &source.schema, &source.relation, id, operation).await.map_err(internal)
}

/// Writes only what differs. Without totals the document has none and no summary rows.
pub(super) async fn save(
    tx: Tx<'_, '_>,
    document: &Calculator,
    id: i64,
    totals: Option<&Totals>,
    actor: Option<Uuid>,
) -> Result<(), Status> {
    let stored = stored(tx, document, id).await?;
    let difference = stored.difference(totals);
    if difference.is_empty() {
        return Ok(());
    }
    let (header, table) = (&document.header, document.family.header);
    let reader = Reader::new(tx, header, table).await?;
    let (previous, revision) = reader.read(tx, id).await?;
    let mut planned = PhysicalRow::from_storage(HashMap::new());
    for (role, _) in &stored.totals {
        let name = &document.fields.physical[role];
        planned.insert(name.clone(), match totals.map(|t| *t.amount(*role)) {
            Some(value) if reader.types[name] == FieldType::Money => Cell::Money(value),
            Some(value) => Cell::Decimal(*value.amount()),
            None => Cell::Empty,
        });
    }
    let hook = Hook { source: header, qualified: header.read_sql(), table, id, actor };
    hook.run(tx, RowPhase::BeforeWrite, revision, &previous, &planned).await?;
    // The saved version holds the summary rows too, so they change only after it.
    prepare(tx, header, table, id, planned.keys().cloned().collect(), RowMutationKind::Update, actor).await?;

    let touched = save_summary(tx, document, id, totals, &difference, actor).await?;
    if difference.totals {
        let assignments = stored.totals.iter().enumerate()
            .map(|(index, (role, _))| format!("{} = ${}", document.fields.sql(*role), index + 2))
            .collect::<Vec<_>>();
        let mut query = sqlx::query(AssertSqlSafe(format!(
            "UPDATE {} SET {} WHERE id = $1",
            header.physical_relation(),
            assignments.join(", ")
        )))
        .bind(id);
        for (role, _) in &stored.totals {
            query = query.bind(totals.map(|t| *t.amount(*role).amount()));
        }
        query.execute(&mut **tx).await.map_err(storage_error)?;
    }
    crate::ledgers::refresh::recompute_scripts(tx, &document.summary.schema, &touched).await?;
    crate::ledgers::refresh::recompute_scripts(tx, &header.schema, &BTreeSet::from([(table, id)])).await?;

    let (current, revision) = reader.read(tx, id).await?;
    let postings = crate::ledgers::posting::load(&mut **tx, table).await?;
    if !postings.is_empty() {
        let mut targets = BTreeSet::new();
        crate::ledgers::posting::reconcile(tx, &header.schema, table, id, revision, &current, &postings, &mut targets).await?;
        crate::ledgers::refresh::recompute_targets(tx, &header.schema, &targets).await?;
    }
    let mut changes = current;
    changes.retain(|name, value| {
        reader.types.contains_key(name) && !value.same_value(previous.get(name).unwrap_or(&Cell::Empty))
    });
    hook.run(tx, RowPhase::AfterWrite, revision, &previous, &changes).await?;
    crate::modules::accounting::posting::sync_after_parent_update(tx, table, id, &previous, &changes, actor).await?;
    index(tx, header, id, SearchIndexOperation::Upsert).await
}

/// The modules that follow a document see its new totals like any other edit.
struct Hook<'a> {
    source: &'a TableSource,
    qualified: String,
    table: i64,
    id: i64,
    actor: Option<Uuid>,
}
impl Hook<'_> {
    async fn run(
        &self,
        tx: Tx<'_, '_>,
        phase: RowPhase,
        revision: i64,
        previous: &PhysicalRow<Cell>,
        changes: &PhysicalRow<Cell>,
    ) -> Result<(), Status> {
        let context = RowContext {
            table: TableContext {
                schema_id: self.source.schema_id,
                profile_name: &self.source.schema,
                table_definition_id: self.table,
                table_name: &self.source.relation,
                qualified_table: &self.qualified,
            },
            mutation: RowMutation::Update,
            record_id: Some(self.id),
            revision,
            actor_id: self.actor,
            previous: Some(previous),
            changes: Some(changes),
            options: None,
        };
        crate::capabilities::registry().row(tx, phase, &context).await.map(|_| ())
    }
}

/// Returns the rows it wrote.
async fn save_summary(
    tx: Tx<'_, '_>,
    document: &Calculator,
    id: i64,
    totals: Option<&Totals>,
    difference: &Difference<'_>,
    actor: Option<Uuid>,
) -> Result<BTreeSet<(i64, i64)>, Status> {
    let (source, table, fields) = (&document.summary, document.family.summary, &document.fields);
    let relation = source.physical_relation();
    let values = [Base, Vat, Reason, ReasonCode].into_iter().filter(|role| fields.physical.contains_key(role)).collect::<Vec<_>>();
    let mut touched = BTreeSet::new();
    let changed = difference.changed.iter().map(|(row, group)| (Some(*row), *group));
    for (row, group) in changed.chain(difference.added.iter().map(|group| (None, *group))) {
        let sql = if let Some(row) = row {
            let columns = values.iter().map(|role| fields.physical[role].clone()).collect();
            prepare(tx, source, table, row, columns, RowMutationKind::Update, actor).await?;
            let assignments = values.iter().enumerate()
                .map(|(index, role)| format!("{} = ${}", fields.sql(*role), index + 2))
                .collect::<Vec<_>>();
            format!("UPDATE {relation} SET {} WHERE id = $1 RETURNING id", assignments.join(", "))
        } else {
            let columns = [SummaryOwner].iter().chain(&values).chain(&[SummaryCategory, SummaryRate])
                .map(|role| fields.sql(*role))
                .collect::<Vec<_>>();
            let parameters = (1..=columns.len()).map(|n| format!("${n}")).collect::<Vec<_>>();
            format!("INSERT INTO {relation} ({}) VALUES ({}) RETURNING id", columns.join(", "), parameters.join(", "))
        };
        let reason = totals.and_then(|t| t.reason(group));
        let mut query = sqlx::query_scalar::<_, i64>(AssertSqlSafe(sql)).bind(row.unwrap_or(id));
        for role in &values {
            query = match role {
                Base => query.bind(*group.base.amount()),
                Vat => query.bind(*group.vat.amount()),
                Reason => query.bind(reason.and_then(|r| r.text.clone())),
                _ => query.bind(reason.and_then(|r| r.code.clone())),
            };
        }
        if row.is_none() {
            query = query.bind(group.category.code()).bind(group.rate);
        }
        let written = query.fetch_one(&mut **tx).await.map_err(storage_error)?;
        if row.is_none() {
            link_positions::after_write(tx, table, source, written, None).await?;
        }
        index(tx, source, written, SearchIndexOperation::Upsert).await?;
        touched.insert((table, written));
    }
    for &row in &difference.removed {
        prepare(tx, source, table, row, vec![], RowMutationKind::Delete, actor).await?;
        let revision: i64 = sqlx::query_scalar(AssertSqlSafe(format!(
            "UPDATE {relation} SET deleted = TRUE WHERE id = $1 RETURNING row_revision"
        )))
        .bind(row)
        .fetch_one(&mut **tx)
        .await
        .map_err(storage_error)?;
        sqlx::query("DELETE FROM table_row_link_positions WHERE table_definition_id = $1 AND row_id = $2")
            .bind(table)
            .bind(row)
            .execute(&mut **tx)
            .await
            .map_err(internal)?;
        let event = RowAuditEventSpec {
            schema_id: source.schema_id,
            table_definition_id: Some(table),
            row_id: Some(row),
            event_kind: RowAuditEventKind::RowSoftDeleted,
            actor_id: actor,
            row_revision: Some(revision),
            version_number: None,
            reason: String::new(),
            details: serde_json::json!({}),
        };
        record_row_audit_event(&mut **tx, event).await?;
        index(tx, source, row, SearchIndexOperation::Delete).await?;
    }
    Ok(touched)
}

#[cfg(test)]
mod tests {
    use super::*;
    use vat_calculation::{Line, calculate};

    fn totals(amount: i64) -> Totals {
        let currency = common::iso_money::require_iso_currency_code("EUR").unwrap();
        let rate = Some(Decimal::from(20));
        let line = Line { net: IsoMoney::from_decimal(Decimal::from(amount), currency), category: VatCategory::Standard, rate };
        Totals { summary: calculate(currency, [line]).unwrap(), reasons: BTreeMap::new() }
    }

    fn stored(net: Option<i64>, base: i64) -> Stored {
        Stored {
            rows: vec![Row {
                id: 7,
                category: Some("S".into()),
                rate: Some(Decimal::new(200, 1)),
                base: Some(Decimal::from(base)),
                tax: Some(Decimal::from(base / 5)),
                reason: None,
                reason_code: None,
            }],
            totals: vec![(Net, net.map(Decimal::from))],
            has_reason: true,
            has_code: true,
        }
    }

    #[test]
    fn equal_values_written_differently_are_no_change() {
        assert!(stored(Some(100), 100).matches(Some(&totals(100))));
        assert!(!stored(Some(100), 100).matches(None));
        let summary = totals(200);
        let current = stored(Some(200), 100);
        let difference = current.difference(Some(&summary));
        assert_eq!(difference.changed.iter().map(|(id, _)| *id).collect::<Vec<_>>(), [7]);
        assert!(!difference.totals && difference.added.is_empty() && difference.removed.is_empty());
    }

    #[test]
    fn filling_an_empty_total_loses_nothing_but_replacing_one_does() {
        assert!(!stored(None, 100).loses(Some(&totals(100))));
        assert!(stored(Some(99), 100).loses(Some(&totals(100))));
        assert!(stored(None, 99).loses(Some(&totals(100))));
        assert!(stored(None, 100).loses(None));
    }
}
