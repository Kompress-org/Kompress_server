//! Runs a connection from its button. One click does what a person would do by
//! filling in the new rows and saving them, after a check of all rows together.
//! It has its own way to the tables and never goes through a review.
use super::super::setup::button::{Stock, Wiring};
use super::data::{Filter, Record, Store};
use super::evaluate::{Eval, Values, fit, input};
use super::plan::{Edit, Plan};
use super::sources::Scope;
use super::*;
use crate::{
    auth::rbac::{self, action},
    capabilities::contracts::RowContext,
    error::{database, internal},
    ledgers::numeric::ledger::exact_quantity_add,
    tables_data::{
        grpc::UserTablePreferences,
        operations::{row_batch::RowBatch, value_overrides},
    },
};
use rust_decimal::Decimal;
use sqlx::{PgConnection, types::Json};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use uuid::Uuid;

tokio::task_local! {
    /// The table, row and column that the running button may set to its value.
    static SUCCESS: (i64, i64, i64);
}

/// Quantities by item. Their order is also the order in which items are locked.
type Totals = BTreeMap<i64, Decimal>;

enum Balance {
    Covered,
    /// Rows entered earlier already took exactly what the record asks for.
    Taken,
    Refused(api::ButtonResult),
}

struct Run {
    scope: Scope,
    wiring: Wiring,
    /// The stored value of a record that has run.
    done: Cell,
}

fn stale() -> Status {
    crate::modules::stale_change(crate::i18n::status(Code::Aborted, "server-connect-button-stale"))
}

fn add(total: Decimal, quantity: Decimal) -> Result<Decimal> {
    exact_quantity_add(total, quantity)
        .ok_or_else(|| crate::i18n::status(Code::InvalidArgument, "server-connect-review-calculation"))
}

fn quantity_text(value: Decimal) -> String {
    common::decimal::format_decimal(&value.normalize())
}

pub(super) async fn state(store: &mut Store<'_>, request: &api::ButtonRequest) -> Result<api::ButtonState> {
    let run = Run::load(store, request).await?;
    let table = run.source_table()?.id;
    let Some(source) = store.get_by_id(table, request.source, false).await? else {
        return Ok(api::ButtonState::Hidden);
    };
    if run.finished(&source) {
        return Ok(api::ButtonState::Done);
    }
    // A closed record stays as it is, and its last state does not say whether the button ran before.
    let shown = run.wiring.success.shown;
    let closed = store.relation(table).await?.column(shown)?.field_type.enum_ledger_options()
        .is_some_and(|options| matches!(source.cells.get(&shown), Some(Cell::Text(state)) if options.is_final(state)));
    if closed {
        return Ok(api::ButtonState::Hidden);
    }
    if !run.scope.matches(&source) || write::revision(store.db, table, source.id).await? != Some(request.revision) {
        return Ok(api::ButtonState::Blocked);
    }
    run.authorize(store).await?;
    Ok(api::ButtonState::Ready)
}

/// The caller commits only a completed result. Dropping the batch undoes everything else.
pub(super) async fn press(
    batch: &mut RowBatch<'_>,
    role: &str,
    actor: Uuid,
    preferences: &UserTablePreferences,
    request: &api::ButtonRequest,
) -> Result<api::ButtonResult> {
    let completed = api::ButtonResult { outcome: api::ButtonOutcome::Completed.into(), ..Default::default() };
    let mut store = Store::new(batch.connection(), role);
    store.today = jiff::Timestamp::now().in_tz(&preferences.timezone).map_err(internal)?.date();
    let run = Run::load(&mut store, request).await?;
    let table = run.source_table()?.id;
    let source = store.get_by_id(table, request.source, false).await?.ok_or_else(stale)?;
    store.lock(table, source.id).await?;
    // The answer to an earlier click can have been lost. It must not run a second time.
    if run.finished(&source) {
        return Ok(completed);
    }
    if write::revision(store.db, table, source.id).await? != Some(request.revision) {
        return Err(stale());
    }
    if !run.scope.matches(&source) {
        return Err(crate::i18n::status(Code::FailedPrecondition, "server-connect-review-condition"));
    }
    run.authorize(&mut store).await?;

    let mut plan = run.prepare(&mut store, &source).await?;
    if let Some(stock) = &run.wiring.stock {
        match balance(&mut store, stock, &plan, source.id).await? {
            Balance::Covered => {}
            Balance::Taken => {
                plan.edits.clear();
                plan.version_rows.clear();
            }
            Balance::Refused(result) => return Ok(result),
        }
    }
    let success = run.success(&mut store, source.id).await?;
    let written = (success.table.id, success.row.ok_or_else(invalid)?, run.wiring.success.column);
    plan.edits.push(success);

    let mut relations = store.into_relations();
    let apply = plan.apply(batch, run.scope.schema, &run.scope.definition, actor, preferences, &mut relations);
    // Saves that follow the new rows are not the person's own, as after an allowed review.
    SUCCESS.scope(written, taken::FOLLOWING.scope(Default::default(), apply)).await?;
    // Another posting can outweigh the new state. The record would run again then.
    let mut store = Store::with_relations(batch.connection(), role, relations);
    if !run.finished(&store.get(table, source.id).await?) {
        return Err(run.no_writer()?);
    }
    Ok(completed)
}

impl Run {
    async fn load(store: &mut Store<'_>, request: &api::ButtonRequest) -> Result<Self> {
        let scope = Scope::load(store, &request.profile_name, &request.connection).await?;
        let pair = need(&need(&scope.definition.button)?.on_success)?;
        let Some(api::value::Kind::Fixed(value)) = &need(&pair.value)?.kind else {
            return Err(invalid());
        };
        let wiring = Wiring::load(store.db, &scope.definition).await?;
        let relation = store.relation(need(&scope.definition.source)?.id).await?;
        let shown = relation.column(wiring.success.shown)?;
        let done = fit(input(value, Some(shown))?, shown)?;
        Ok(Self { scope, wiring, done })
    }

    fn source_table(&self) -> Result<&api::Table> {
        need(&self.scope.definition.source)
    }

    fn finished(&self, source: &Record) -> bool {
        source.cells.get(&self.wiring.success.shown).is_some_and(|now| now.same_value(&self.done))
    }

    fn no_writer(&self) -> Result<Status> {
        let pair = need(&need(&self.scope.definition.button)?.on_success)?;
        let table = need(&need(&pair.column)?.table)?.name.clone();
        Ok(crate::i18n::status_args(Code::FailedPrecondition, "server-connect-button-writer", &[("table", table)]))
    }

    async fn authorize(&self, store: &mut Store<'_>) -> Result<()> {
        for target in self.scope.definition.groups.iter().flat_map(|group| &group.targets) {
            let table = need(&target.table)?.id;
            store.relation(table).await?;
            rbac::authorize_catalogue_on(store.db, store.role, table, action::INSERT).await?;
        }
        if let Some(stock) = &self.wiring.stock {
            store.relation(stock.items).await?;
        }
        store.relation(self.wiring.success.table).await?;
        rbac::authorize_catalogue_on(store.db, store.role, self.wiring.success.table, action::UPDATE).await
    }

    async fn prepare(&self, store: &mut Store<'_>, root: &Record) -> Result<Plan> {
        store.set_cache_reads(true);
        let document = self.scope.document(store, root, false, None).await?;
        let mut plan = Plan::default();
        let mut numbers = HashMap::new();
        let mut earlier = HashMap::new();
        for group in &self.scope.definition.groups {
            let path = document.source_path(root, group);
            if path.rows.is_empty() {
                let table = need(&need(&group.each)?.table)?.name.clone();
                return Err(crate::i18n::status_args(
                    Code::FailedPrecondition, "server-connect-button-empty", &[("table", table)],
                ));
            }
            for source in path.rows {
                let mut eval = Eval {
                    store, path: &path, source, rows: earlier.clone(),
                    answer: &api::Answer::default(), numbers: &mut numbers,
                    parts: vec![], defaults: Default::default(), questions: vec![],
                    missing_result: false, allow_fixed: true, person_only: Default::default(),
                };
                for target in &group.targets {
                    new_row(&mut plan, &mut eval, target).await?;
                }
                plan.track_versions(&eval, &self.scope, group)?;
                if group.each.is_none() {
                    earlier = eval.rows;
                }
            }
        }
        store.set_cache_reads(false);
        Ok(plan)
    }

    /// The change that marks the record, in the record itself or in the one row that posts its state.
    async fn success(&self, store: &mut Store<'_>, source: i64) -> Result<Edit> {
        let pair = need(&need(&self.scope.definition.button)?.on_success)?;
        let table = need(&need(&pair.column)?.table)?;
        let row = match self.wiring.success.link {
            None => source,
            Some(column) => {
                let filter = Filter { tests: vec![(column, vec![link(source)])], ..Default::default() };
                let rows = store.rows(table.id, filter).await?;
                let [writer] = rows.as_slice() else {
                    return Err(self.no_writer()?);
                };
                store.lock(table.id, writer.id).await?;
                writer.id
            }
        };
        let relation = store.relation(table.id).await?;
        let stored = taken::seal_values(std::slice::from_ref(pair), &relation)?;
        let values = taken::public_names(store, table.id, &relation, stored).await?;
        Ok(Edit { table: table.clone(), sources: Vec::new(), row: Some(row), values, keep_empty: Vec::new() })
    }
}

/// Supplies every mapped input. A blank stays blank, so that nothing copied from a
/// linked record, such as its current batch or price, takes its place.
async fn new_row(plan: &mut Plan, eval: &mut Eval<'_, '_>, target: &api::Target) -> Result<()> {
    let table = need(&target.table)?;
    let relation = eval.store.relation(table.id).await?;
    let mut values = Values::new();
    let mut sources = Vec::new();
    for pair in &target.pairs {
        let column = need(&pair.column)?;
        let expr = need(&pair.value)?;
        let value = fit(eval.value(expr, Some(column)).await?, relation.column(column.id)?)?;
        if eval.missing_result {
            return Err(crate::i18n::status(Code::InvalidArgument, "server-connect-review-calculation"));
        }
        if blank(&value) {
            sources.extend(eval.blank_sources(expr, column).await?);
        }
        values.insert(column.id, value);
    }
    let row = plan.push(table, None, values, Vec::new());
    eval.rows.insert(target.key.clone(), row);
    plan.edits.last_mut().ok_or_else(invalid)?.sources = sources;
    Ok(())
}

async fn item_label(store: &mut Store<'_>, stock: &Stock, item: i64) -> Result<String> {
    match store.label(stock.items, item).await {
        Err(error) if error.code() == Code::PermissionDenied => Ok(format!("#{item}")),
        label => label,
    }
}

async fn demanded(store: &mut Store<'_>, stock: &Stock, plan: &Plan) -> Result<Totals> {
    let mut totals = Totals::new();
    for edit in plan.edits.iter().filter(|edit| edit.table.id == stock.table) {
        let Some(item) = edit.values.get(&stock.item).and_then(Cell::link_id).filter(|id| *id > 0) else {
            let name = store.relation(stock.table).await?.column(stock.item)?.display_name.clone();
            return Err(crate::i18n::status_args(Code::InvalidArgument, "server-connect-required", &[("name", name)]));
        };
        let quantity = match edit.values.get(&stock.quantity) {
            Some(Cell::Decimal(quantity)) if *quantity > Decimal::ZERO => *quantity,
            _ => {
                let item = item_label(store, stock, item).await?;
                return Err(crate::i18n::status_args(
                    Code::InvalidArgument, "server-connect-button-quantity", &[("item", item)],
                ));
            }
        };
        let total = totals.entry(item).or_default();
        *total = add(*total, quantity)?;
    }
    Ok(totals)
}

/// What rows entered earlier took from each item. A retired one still counts in the balance.
async fn already_taken(store: &mut Store<'_>, stock: &Stock, source: i64) -> Result<Totals> {
    let filter = Filter {
        tests: vec![(stock.owner, vec![link(source)])],
        include_retired: true,
        ..Default::default()
    };
    let mut totals = Totals::new();
    for row in store.rows(stock.table, filter).await? {
        let item = row.cells.get(&stock.item).ok_or_else(invalid)?.link_id();
        let quantity = row.cells.get(&stock.quantity).ok_or_else(invalid)?;
        if let (Some(item), Cell::Decimal(quantity)) = (item, quantity) {
            let total = totals.entry(item).or_default();
            *total = add(*total, *quantity)?;
        }
    }
    // Rows that cancel each other out leave nothing taken.
    totals.retain(|_, total| !total.is_zero());
    Ok(totals)
}

async fn balance(store: &mut Store<'_>, stock: &Stock, plan: &Plan, source: i64) -> Result<Balance> {
    let required = demanded(store, stock, plan).await?;
    let taken = already_taken(store, stock, source).await?;
    let items: BTreeSet<i64> = required.keys().chain(taken.keys()).copied().collect();
    // In the same order for everybody, so that two records wanting the same items cannot block each other.
    for &item in &items {
        store.lock(stock.items, item).await?;
    }
    let available = if taken.is_empty() {
        let filter = Filter { ids: items.iter().copied().collect(), include_retired: true, ..Default::default() };
        let mut balances = Totals::new();
        for row in store.rows(stock.items, filter).await? {
            let quantity = match row.cells.get(&stock.balance).ok_or_else(invalid)? {
                Cell::Decimal(quantity) => *quantity,
                _ => Decimal::ZERO,
            };
            balances.insert(row.id, quantity);
        }
        balances
    } else {
        taken.clone()
    };
    let mut differences = Vec::new();
    for item in items {
        let required = required.get(&item).copied().unwrap_or_default();
        let available = available.get(&item).copied().unwrap_or_default();
        if available == required || taken.is_empty() && available > required {
            continue;
        }
        differences.push(api::Difference {
            item,
            display: item_label(store, stock, item).await?,
            required: quantity_text(required),
            available: quantity_text(available),
            missing: quantity_text(add(required, -available)?),
        });
    }
    let outcome = match (differences.is_empty(), taken.is_empty()) {
        (true, true) => return Ok(Balance::Covered),
        (true, false) => return Ok(Balance::Taken),
        (false, true) => api::ButtonOutcome::Shortage,
        (false, false) => api::ButtonOutcome::Mismatch,
    };
    Ok(Balance::Refused(api::ButtonResult { outcome: outcome.into(), differences }))
}

/// Nobody can pick or import the value of a button, and no calculation can take it back.
/// People can still move the record on by hand, for example to cancel it.
pub(in crate::modules::connect_tables) async fn guard_success(
    db: &mut PgConnection,
    context: &RowContext<'_, ()>,
) -> Result<()> {
    let table = context.table.table_definition_id;
    let Some(row) = context.record_id else {
        return Ok(());
    };
    let rules: Vec<Json<api::Pair>> = sqlx::query_scalar(
        "SELECT c.definition #> '{button,on_success}'
         FROM table_connection_tables t JOIN table_connections c ON c.id = t.connection_id
         WHERE t.table_id = $1 AND (c.definition #>> '{button,on_success,column,table,id}')::bigint = $1",
    )
    .bind(table)
    .fetch_all(&mut *db)
    .await
    .map_err(database)?;
    if rules.is_empty() {
        return Ok(());
    }
    let mut store = Store::new(db, rbac::SUPERADMIN);
    let relation = store.relation(table).await?;
    let current = store.get_by_id(table, row, true).await?.ok_or_else(missing)?;
    for Json(pair) in rules {
        for (column, value) in taken::seal_values(std::slice::from_ref(&pair), &relation)? {
            let name = &relation.column(column)?.physical_name;
            let before = match context.previous.map(|previous| previous.get(name)) {
                None => false,
                Some(Some(old)) => old.same_value(&value),
                // This write did not touch the column.
                Some(None) => continue,
            };
            let after = current.cells.get(&column).is_some_and(|now| now.same_value(&value));
            let refused = if after && !before {
                let allowed = SUCCESS.try_with(|written| *written == (table, row, column)).unwrap_or(false);
                (!allowed).then_some("server-connect-button-reserved")
            } else if before && !after {
                let calculated = value_overrides::targets(&mut *store.db, table).await?.contains_key(name)
                    && !value_overrides::overridden_columns(&mut *store.db, table, row).await?.contains(name);
                calculated.then_some("server-connect-button-keep")
            } else {
                None
            };
            if let Some(key) = refused {
                let args = [("table", context.table.table_name.to_owned())];
                return Err(crate::i18n::status_args(Code::FailedPrecondition, key, &args));
            }
        }
    }
    Ok(())
}
