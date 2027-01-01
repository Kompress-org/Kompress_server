//! Version actions run in an isolated Steel context after settlement. Only
//! allowlisted expressions reach the VM. Names and record values enter as
//! bindings, never as executable text. Form previews have no such context.
use std::collections::{BTreeMap, BTreeSet};

use common::steel::{ScriptValue, money::{ScriptMoney, script_number}};
use common::proto::kompress::tables_data as wire;
use sqlx::{PgPool, Postgres, Transaction, types::Json};
use uuid::Uuid;
use steel::parser::{ast::ExprKind, parser::Parser};
use steel::rvals::{FromSteelVal, SteelVal};
use steel::steel_vm::{engine::Engine, register_fn::RegisterFn};
use tonic::{Code, Status};

use crate::catalog::shared::{
    column_mapping::{TableColumnMapping, load_table_column_mappings},
    row_data::{ColumnNames, read_stored_row, stored_row_select},
    table_source,
    table_resolution::{ResolvedTable, require_data_scope, resolve_visible_table},
};
use crate::error::{database, internal};
use crate::script_support::{
    naming::{literal_at, requote},
    source_edit::{SourceEdit, apply_edits},
};
use crate::table_script::validation::{ScriptFieldTypePolicy, validate_event_condition};
use crate::tables_data::write_transaction::OnFailure;
use super::{Trigger, save, stale};

type Bindings = BTreeMap<String, i64>;
type Changes = BTreeMap<i64, Change>;

#[derive(Clone)]
struct Change {
    initial: Option<ScriptValue>,
    current: ScriptValue,
    changed: bool,
}

impl Change {
    fn value(&self, settled: bool) -> Option<&ScriptValue> {
        if settled { Some(&self.current) } else { self.initial.as_ref() }
    }

    fn present(&self, settled: bool) -> bool {
        !matches!(self.value(settled), None | Some(ScriptValue::Empty))
    }
}

pub(super) fn invalid() -> Status {
    crate::i18n::status(Code::InvalidArgument, "server-version-hook-invalid")
}

pub(super) fn name(value: &str) -> Result<String, Status> {
    let value = value.trim();
    if value.is_empty() || value.chars().count() > 160 || value.chars().any(char::is_control) {
        return Err(crate::i18n::status(
            Code::InvalidArgument,
            "server-version-name-invalid",
        ));
    }
    Ok(value.to_owned())
}

fn args<'a>(expr: &'a ExprKind, function: &str) -> Option<&'a [ExprKind]> {
    let ExprKind::List(list) = expr else {
        return None;
    };
    (list.first_ident()?.resolve() == function).then(|| &list.args[1..])
}

fn literal(expr: &ExprKind) -> Result<String, Status> {
    expr.to_string_literal().ok_or_else(invalid)
}

// Steel evaluates the condition. This walk binds literal column aliases to
// stable ids and keeps mutations out of the event expression.
fn references(expr: &ExprKind, fields: &mut Vec<(String, (usize, usize))>, depth: usize) -> Result<(), Status> {
    if depth > 32 {
        return Err(invalid());
    }
    let ExprKind::List(list) = expr else {
        return match expr {
            ExprKind::Atom(atom) if atom.ident().is_none() => Ok(()),
            ExprKind::If(branch) => {
                for part in [&branch.test_expr, &branch.then_expr, &branch.else_expr] {
                    references(part, fields, depth + 1)?;
                }
                Ok(())
            }
            _ => Err(invalid()),
        };
    };
    let head = list.first_ident().ok_or_else(invalid)?;
    let inputs = &list.args[1..];
    match head.resolve() {
        "changed?" | "steel_get_column" | "changed-to?" | "has-var?" => {
            if inputs.len() != if head.resolve() == "changed-to?" { 2 } else { 1 } {
                return Err(invalid());
            }
            fields.push(literal_at(list, 1)?);
        }
        "create-version" | "enum-push" | "boolean-contribute" | "quantity-add"
        | "quantity-subtract" | "steel_related_aggregate" | "steel_related_count_rows"
        | "steel_related_exists" | "set-precision" | "clear-precision" => return Err(invalid()),
        _ => (),
    }
    for input in inputs {
        references(input, fields, depth + 1)?;
    }
    Ok(())
}

fn validate(
    engine: &mut Engine,
    script: &str,
    mut condition: impl FnMut(&ExprKind, &ExprKind, &[(String, (usize, usize))]) -> Result<(), Status>,
) -> Result<BTreeSet<String>, Status> {
    if script.len() > 4096 {
        return Err(invalid());
    }
    let expressions = Parser::parse(script).map_err(|_| invalid())?;
    if expressions.is_empty() || expressions.len() > 32 {
        return Err(invalid());
    }
    let mut fields = BTreeSet::new();
    for expr in expressions {
        let Some([guard, body]) = args(&expr, "when") else { return Err(invalid()) };
        let Some([label]) = args(body, "create-version") else { return Err(invalid()) };
        name(&literal(label)?)?;
        let mut inputs = Vec::new();
        references(guard, &mut inputs, 0)?;
        if inputs.is_empty() {
            return Err(invalid());
        }
        condition(&expr, guard, &inputs)?;
        fields.extend(inputs.into_iter().map(|(alias, _)| alias));
    }
    common::steel::whitelist::validate_script_with_extra_names(
        engine, script, &["changed?", "changed-to?", "create-version"],
    ).map_err(|_| invalid())?;
    Ok(fields)
}

fn bind(
    script: &str,
    columns: &[TableColumnMapping],
    projected: &[i64],
) -> Result<Bindings, Status> {
    if script.trim().is_empty() {
        return Ok(Bindings::new());
    }
    let names = ColumnNames::from_mappings(columns)?;
    let mut bindings = Bindings::new();
    validate(&mut Engine::new(), script, |_, guard, inputs| {
        let mut fields = Vec::new();
        for (alias, _) in inputs {
            let physical = names.physical(alias)?;
            let field = columns.iter().find(|c| c.physical_name == physical).ok_or_else(invalid)?;
            // A linked projection (including an override's fallback) has no
            // complete before/after image in the owning table's write queue.
            if projected.contains(&field.id) || field.row_currency.amount_source().is_some()
                || crate::column_types::storage::Storage::of(&field.field_type).is_none()
            {
                return Err(crate::i18n::status_args(Code::InvalidArgument,
                    "server-version-virtual-input", &[("column", alias.clone())]));
            }
            if field.field_type.prohibits_script_reference() {
                return Err(invalid());
            }
            bindings.insert(alias.clone(), field.id);
            fields.push((alias.as_str(), field));
        }
        validate_event_condition(guard, fields.into_iter())
    })?;
    Ok(bindings)
}

/// Rewrite only column arguments, using their original ids even across a swap.
/// Stale editors must reload before saving the renamed rule.
pub(crate) async fn rename_columns(
    tx: &mut Transaction<'_, Postgres>,
    table: i64,
    renames: &[(i64, String, String)],
) -> Result<(), Status> {
    if renames.is_empty() {
        return Ok(());
    }
    let hooks = sqlx::query_as::<_, (i64, String, Json<Bindings>)>(
        "SELECT schema_id, script, bindings FROM record_version_hooks
         WHERE table_id = $1 AND bindings <> '{}'::jsonb FOR UPDATE",
    ).bind(table).fetch_all(&mut **tx).await.map_err(database)?;
    for (scope, script, Json(bindings)) in hooks {
        let mut edits = Vec::new();
        let mut updated = Bindings::new();
        validate(&mut Engine::new(), &script, |_, _, inputs| {
            for (alias, (start, end)) in inputs {
                let id = *bindings.get(alias).ok_or_else(invalid)?;
                let replacement = renames.iter().find(|(key, _, _)| *key == id)
                    .map_or(alias, |(_, _, name)| name);
                if replacement != alias {
                    edits.push(SourceEdit {
                        start: *start, end: *end,
                        replacement: requote(script.get(*start..*end), replacement),
                    });
                }
                updated.insert(replacement.clone(), id);
            }
            Ok(())
        })?;
        if edits.is_empty() {
            continue;
        }
        let source = apply_edits(&script, edits).map_err(internal)?;
        if source.len() > 4096 {
            return Err(invalid());
        }
        sqlx::query(
            "UPDATE record_version_hooks SET script = $1, bindings = $2, revision = revision + 1
             WHERE table_id = $3 AND schema_id = $4",
        ).bind(source).bind(Json(updated)).bind(table).bind(scope)
            .execute(&mut **tx).await.map_err(database)?;
    }
    Ok(())
}

fn matches_value(value: &ScriptValue, expected: &SteelVal) -> Result<bool, String> {
    Ok(match (value, expected) {
        (ScriptValue::Money(amount), _) => {
            let expected = ScriptMoney::from_steelval(expected).map_err(|error| error.to_string())?;
            amount == expected.inner()
        }
        (ScriptValue::Decimal(amount), _) => amount == &script_number(expected)?,
        (ScriptValue::Boolean(value), SteelVal::BoolV(want)) => value == want,
        (ScriptValue::Text(value), SteelVal::StringV(want)) => value.as_str() == want.as_str(),
        (ScriptValue::Empty, _) => matches!(expected, SteelVal::Void),
        _ => return Err(invalid().message().to_owned()),
    })
}

fn fired(script: &str, bindings: &Bindings, changes: &Changes) -> Result<BTreeSet<String>, Status> {
    use std::sync::{Arc, atomic::{AtomicBool, Ordering}};
    let mut values = BTreeMap::new();
    for (column, id) in bindings {
        values.insert(column.clone(), changes.get(id).ok_or_else(invalid)?.clone());
    }
    let mut engine = Engine::new();
    // A missing unguarded input suppresses only its own rule. Steel's void
    // would otherwise act as true for an empty Boolean or fail money math.
    let mut before = Vec::new();
    let mut after = Vec::new();
    let referenced = validate(&mut engine, script, |rule, guard, _| {
        let required = crate::table_script::dependencies::required_own_inputs(guard)?;
        for (settled, edits) in [(false, &mut before), (true, &mut after)] {
            if required.iter().any(|key| !values.get(key).is_some_and(|change| change.present(settled))) {
                let span = rule.span();
                edits.push(SourceEdit {
                    start: span.start as usize, end: span.end as usize, replacement: " #false ".into(),
                });
            }
        }
        Ok(())
    })?;
    if referenced.iter().ne(bindings.keys()) {
        return Err(invalid());
    }
    let initial_script = apply_edits(script, before).map_err(internal)?;
    let settled_script = apply_edits(script, after).map_err(internal)?;
    steel_decimal::FunctionRegistry::register_all(&mut engine);
    common::steel::money::register(&mut engine);
    let insert = values.values().all(|change| change.initial.is_none());
    let values = Arc::new(values);
    let settled = Arc::new(AtomicBool::new(false));
    let after = settled.clone();
    let transitions = values.clone();
    engine.register_fn("changed-to?", move |column: String, expected: SteelVal| -> Result<bool, String> {
        let change = transitions.get(&column).ok_or_else(|| invalid().message().to_owned())?;
        Ok(after.load(Ordering::Relaxed) && change.changed && matches_value(&change.current, &expected)?)
    });
    let after = settled.clone();
    let changed = values.clone();
    engine.register_fn("changed?", move |column: String| {
        after.load(Ordering::Relaxed) && changed.get(&column).is_some_and(|change| change.changed)
    });
    let after = settled.clone();
    let presence = values.clone();
    engine.register_fn("has-var?", move |column: String| {
        presence.get(&column).is_some_and(|change| change.present(after.load(Ordering::Relaxed)))
    });
    let after = settled.clone();
    engine.register_fn("steel_get_column", move |column: String| -> Result<SteelVal, String> {
        let value = values.get(&column)
            .and_then(|change| change.value(after.load(Ordering::Relaxed)))
            .ok_or_else(|| invalid().message().to_owned())?;
        value.clone().into_steel_value().map_err(|error| error.to_string())
    });
    // Each top-level when returns its action name or void. Detect entry per
    // rule before merging requests, as two guards may have the same name.
    engine.register_fn("create-version", |label: String| label.trim().to_owned());
    let mut run = |final_state, source: String| {
        settled.store(final_state, Ordering::Relaxed);
        engine.compile_and_run_raw_program(source).map_err(|_| invalid())
    };
    let initial = if insert { Vec::new() } else { run(false, initial_script)? };
    let current = run(true, settled_script)?;
    let mut names = BTreeSet::new();
    for (index, value) in current.into_iter().enumerate() {
        if let SteelVal::StringV(label) = value
            && !matches!(initial.get(index), Some(SteelVal::StringV(_)))
        {
            names.insert(name(label.as_str())?);
        }
    }
    Ok(names)
}

/// When the records of a table get a named version in this profile. A table
/// without a policy has revision zero.
pub(crate) async fn policy(
    db: &PgPool,
    input: wire::GetRecordVersionPolicyRequest,
) -> Result<wire::RecordVersionPolicy, Status> {
    let mut tx = db.begin().await.map_err(database)?;
    let scope = require_data_scope(&mut *tx, &input.profile_name).await?;
    let target = resolve_visible_table(&mut *tx, &input.profile_name, &input.table_name).await?;
    let (revision, script, manual, buttons): (i64, String, bool, Vec<String>) = sqlx::query_as(
        "SELECT revision, script, manual, buttons FROM record_version_hooks WHERE table_id = $1 AND schema_id = $2",
    ).bind(target.table_definition_id).bind(scope).fetch_optional(&mut *tx).await.map_err(database)?.unwrap_or_default();
    Ok(wire::RecordVersionPolicy {
        profile_name: input.profile_name, table_name: input.table_name, script, revision, manual, buttons,
    })
}

pub(crate) async fn set_policy(
    db: &PgPool,
    mut input: wire::SetRecordVersionPolicyRequest,
) -> Result<wire::RecordVersionPolicy, Status> {
    let mut tx = db.begin().await.map_err(database)?;
    let scope = require_data_scope(&mut *tx, &input.profile_name).await?;
    let target = resolve_visible_table(&mut *tx, &input.profile_name, &input.table_name).await?;
    let table = target.table_definition_id;
    sqlx::query("SELECT id FROM active_table_definitions WHERE id = $1 FOR UPDATE")
        .bind(table)
        .execute(&mut *tx)
        .await
        .map_err(database)?;
    let revision = store_hook(&mut tx, scope, table, &mut input).await?;
    tx.commit().await.map_err(database)?;
    let wire::SetRecordVersionPolicyRequest { profile_name, table_name, script, manual, buttons, .. } = input;
    Ok(wire::RecordVersionPolicy { profile_name, table_name, script, revision, manual, buttons })
}

pub(crate) async fn store_hook(
    tx: &mut Transaction<'_, Postgres>,
    scope: i64,
    table: i64,
    input: &mut wire::SetRecordVersionPolicyRequest,
) -> Result<i64, Status> {
    if input.buttons.len() > 32 {
        return Err(invalid());
    }
    let mut labels = BTreeSet::new();
    for button in &mut input.buttons {
        *button = name(button)?;
        if !labels.insert(button.clone()) {
            return Err(invalid());
        }
    }
    let columns = load_table_column_mappings(&mut **tx, table, &[]).await.map_err(internal)?;
    let projected = sqlx::query_scalar(
        "SELECT p.output_column_id FROM table_definition_link_projections p
         JOIN table_definition_columns c ON c.id = p.output_column_id WHERE c.table_definition_id = $1",
    ).bind(table).fetch_all(&mut **tx).await.map_err(database)?;
    let bindings = bind(&input.script, &columns, &projected)?;
    sqlx::query_scalar(
        "INSERT INTO record_version_hooks (table_id, revision, script, bindings, schema_id, manual, buttons)
         SELECT $1, 1, $2, $3, $4, $5, $6 WHERE $7::bigint = 0 OR EXISTS (
             SELECT 1 FROM record_version_hooks WHERE table_id = $1 AND schema_id = $4 AND revision = $7)
         ON CONFLICT (table_id, schema_id) DO UPDATE SET revision = record_version_hooks.revision + 1,
             script = EXCLUDED.script, bindings = EXCLUDED.bindings, manual = EXCLUDED.manual, buttons = EXCLUDED.buttons
         WHERE record_version_hooks.revision = $7 RETURNING revision",
    ).bind(table).bind(&input.script).bind(Json(bindings)).bind(scope).bind(input.manual)
        .bind(&input.buttons).bind(input.expected_revision).fetch_optional(&mut **tx).await.map_err(database)?
        .ok_or_else(stale)
}

#[derive(sqlx::FromRow)]
struct Pending {
    table_id: i64,
    row_id: i64,
    scope: i64,
    schema_id: i64,
    schema_name: String,
    table_name: String,
    is_global: bool,
    script: String,
    bindings: Json<Bindings>,
}

/// Decode both row images with the same SQL types and currency selection as
/// normal writes. JSON text would turn false into a truthy string and lose
/// the distinction between an amount and a plain decimal.
async fn changes(
    tx: &mut Transaction<'_, Postgres>,
    table: i64,
    row: i64,
    bindings: &Bindings,
) -> Result<Changes, Status> {
    let ids = bindings.values().copied().collect::<BTreeSet<_>>();
    let mut fields = load_table_column_mappings(&mut **tx, table, &[]).await.map_err(internal)?;
    fields.retain(|field| ids.contains(&field.id));
    if fields.len() != ids.len() {
        return Err(invalid());
    }
    let required = fields.iter().map(|field| field.physical_name.clone()).collect();
    let types = fields.iter().map(|field| (field.physical_name.clone(), field.field_type.clone())).collect();
    let select = stored_row_select(tx, table, &required, &types, &fields, "image.").await?;
    let relation = table_source::load(&mut **tx, table).await?.physical_relation();
    let sql = format!(
        "WITH event AS (
             SELECT initial, final_row FROM pg_temp.record_version_events WHERE table_id = $1 AND row_id = $2
         )
         SELECT 0, {select} FROM jsonb_populate_record(NULL::{relation}, (SELECT initial FROM event)) image
         WHERE (SELECT initial IS NOT NULL FROM event)
         UNION ALL
         SELECT 1, {select} FROM jsonb_populate_record(NULL::{relation}, (SELECT final_row FROM event)) image
         ORDER BY 1",
    );
    let rows = sqlx::query(sqlx::AssertSqlSafe(sql)).bind(table).bind(row)
        .fetch_all(&mut **tx).await.map_err(database)?;
    let mut rows = rows.iter().map(|row| read_stored_row(row, &required, &types, &fields));
    let current = rows.next_back().ok_or_else(invalid)??;
    let initial = rows.next().transpose()?;
    fields.iter().map(|field| {
        let key = &field.physical_name;
        let old = initial.as_ref().map(|row| &row[key]);
        let new = &current[key];
        let kind = Some(&field.field_type);
        Ok((field.id, Change {
            initial: old.map(|value| value.script_value(kind)).transpose()?,
            current: new.script_value(kind)?,
            changed: old.map_or(!new.is_empty(), |value| !value.same_value(new)),
        }))
    }).collect()
}

async fn pending(
    tx: &mut Transaction<'_, Postgres>,
    profile: &str,
) -> Result<Option<Vec<Pending>>, Status> {
    let active = sqlx::query_scalar::<_, bool>(
        "SELECT current_setting('kompress.version_events', true) IS NOT DISTINCT FROM 'on'
             AND current_setting('kompress.reference_refresh', true) IS DISTINCT FROM 'on'
             AND current_setting('kompress.bulk_import', true) IS DISTINCT FROM 'on'",
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(database)?;
    if !active {
        return Ok(None);
    }
    let pending = sqlx::query_as::<_, Pending>(
        "SELECT e.table_id, e.row_id, h.schema_id AS scope, d.schema_id, s.name AS schema_name,
                d.table_name, d.is_global, h.script, h.bindings
         FROM pg_temp.record_version_events e
         JOIN record_version_hooks h ON h.table_id = e.table_id
         JOIN schemas workspace ON workspace.id = h.schema_id AND workspace.name = $1
         JOIN active_table_definitions d ON d.id = e.table_id AND (d.is_global OR d.schema_id = h.schema_id)
         JOIN schemas s ON s.id = d.schema_id
         WHERE h.bindings <> '{}'::jsonb AND e.final_row IS NOT NULL AND COALESCE((e.final_row->>'deleted')::boolean, false) = false
         ORDER BY e.table_id, e.row_id, h.schema_id",
    ).bind(profile).fetch_all(&mut **tx).await.map_err(database)?;
    Ok(Some(pending))
}

pub(crate) async fn finish(
    tx: &mut Transaction<'_, Postgres>,
    actor: Option<Uuid>,
    profile: &str,
) -> Result<(), Status> {
    finish_events(tx, actor, profile, OnFailure::Abort).await
}

/// Isolate evaluation per record and capture per name when the write must
/// survive a missing version. A normal row write still requires every version.
pub(crate) async fn finish_events(
    tx: &mut Transaction<'_, Postgres>,
    actor: Option<Uuid>,
    profile: &str,
    mut policy: OnFailure<'_>,
) -> Result<(), Status> {
    let Some(events) = policy.run(tx, async |tx| pending(tx, profile).await).await? else {
        return Ok(());
    };
    for event in events {
        let Pending {
            table_id: table,
            row_id: row,
            scope,
            schema_id,
            schema_name,
            table_name,
            is_global,
            script,
            bindings: Json(bindings),
        } = event;
        let names = policy.run(tx, async move |tx| {
            let changes = changes(tx, table, row, &bindings).await?;
            if !changes.values().any(|change| change.changed) {
                return Ok(BTreeSet::new());
            }
            tokio::task::spawn_blocking(move || fired(&script, &bindings, &changes))
                .await.map_err(internal)?
        }).await?;
        let target = ResolvedTable {
            schema_id,
            schema_name,
            table_definition_id: table,
            table_name,
            is_global,
        };
        for name in names {
            policy.run(tx, async |tx| {
                save(tx, scope, &target, row, &name, actor.unwrap_or_else(Uuid::nil), Trigger::Event).await?;
                Ok(())
            }).await?;
        }
    }
    // The seal commits immediately and the queue is ON COMMIT DELETE ROWS.
    if matches!(policy, OnFailure::Abort) {
        sqlx::query("DELETE FROM pg_temp.record_version_events")
            .execute(&mut **tx).await.map_err(database)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(initial: Option<&str>, current: &str) -> Change {
        Change {
            initial: initial.map(|value| ScriptValue::Text(value.into())),
            current: ScriptValue::Text(current.into()),
            changed: initial != Some(current),
        }
    }

    #[test]
    fn only_a_final_transition_requests_a_version() {
        let code = r#"(when (changed-to? "Stav" "k") (create-version "Confirmed"))"#;
        let bindings = Bindings::from([("Stav".into(), 17)]);
        for (old, new, count) in [("v", "k", 1), ("k", "k", 0), ("k", "v", 0)] {
            let rows = BTreeMap::from([(17, text(Some(old), new))]);
            let result = fired(code, &bindings, &rows).unwrap();
            assert_eq!(result.len(), count);
        }
    }

    #[test]
    fn compound_conditions_only_fire_on_entry_and_deduplicate_same_name() {
        let code = r#"
          (when (and (changed-to? "Status" "ok") (equal? (steel_get_column "Type") "order"))
            (create-version "Issued"))
          (when (equal? (steel_get_column "Status") "ok") (create-version "Issued"))"#;
        let bindings = Bindings::from([("Status".into(), 1), ("Type".into(), 2)]);
        let mut changes = Changes::from([
            (1, text(None, "ok")),
            (2, text(None, "order")),
        ]);
        assert_eq!(
            fired(code, &bindings, &changes).unwrap(),
            BTreeSet::from(["Issued".into()])
        );
        changes.insert(1, text(Some("ok"), "ok"));
        changes.insert(2, text(Some("order"), "order"));
        assert!(
            fired(code, &bindings, &changes)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn a_new_guard_is_not_masked_by_an_already_true_guard_with_the_same_name() {
        let script = r#"
          (when (equal? (steel_get_column "Status") "ok") (create-version "Issued"))
          (when (changed-to? "Type" "order") (create-version "Issued"))"#;
        let bindings = Bindings::from([("Status".into(), 1), ("Type".into(), 2)]);
        let changes = Changes::from([(1, text(Some("ok"), "ok")), (2, text(Some("draft"), "order"))]);
        assert_eq!(fired(script, &bindings, &changes).unwrap(), BTreeSet::from(["Issued".into()]));
    }

    #[test]
    fn missing_inputs_suppress_only_their_own_rule_and_presence_guards_can_handle_them() {
        let script = r#"
          (when (steel_get_column "Approved") (create-version "Approved"))
          (when (money-gt (steel_get_column "Total") (money-new "EUR" 10)) (create-version "Large"))
          (when (if (has-var? "Approved") (steel_get_column "Approved") (changed? "Title"))
            (create-version "Edited"))"#;
        let bindings = Bindings::from([("Approved".into(), 1), ("Total".into(), 2), ("Title".into(), 3)]);
        let empty = Change { initial: Some(ScriptValue::Empty), current: ScriptValue::Empty, changed: false };
        let mut changes = Changes::from([(1, empty.clone()), (2, empty), (3, text(Some("A"), "B"))]);
        assert_eq!(fired(script, &bindings, &changes).unwrap(), BTreeSet::from(["Edited".into()]));
        changes.get_mut(&1).unwrap().current = ScriptValue::Boolean(false);
        assert!(fired(script, &bindings, &changes).unwrap().is_empty());
    }

    #[test]
    fn rejects_arbitrary_code_and_invalid_action_names() {
        for code in [
            r#"(create-version "Manual")"#,
            r#"(when (changed? "Status") (bump-reference "Product"))"#,
            r#"(when (and (changed? "Status") (map create-version "x")) (create-version "Y"))"#,
            r#"(when (changed? "Status") (create-version " "))"#,
            r#"(create-version (steel_get_column "Name"))"#,
            r#"(when #true (create-version "x"))"#,
            r#"(enum-push "a" "b" "c" "d")"#,
        ] {
            assert!(validate(&mut Engine::new(), code, |_, _, _| Ok(())).is_err());
        }
    }
}
