//! Version actions run in an isolated Steel context after settlement. Only
//! allowlisted expressions reach the VM. Names and record values enter as
//! bindings, never as executable text. Form previews have no such context.
use std::collections::{BTreeMap, BTreeSet};

use common::field_type::FieldType;
use common::proto::kompress::tables_data as wire;
use sqlx::{PgPool, Postgres, Transaction, types::Json};
use uuid::Uuid;
use steel::parser::{ast::ExprKind, parser::Parser};
use steel::rvals::SteelVal;
use steel::steel_vm::{engine::Engine, register_fn::RegisterFn};
use tonic::{Code, Status};

use crate::catalog::shared::{
    column_mapping::{TableColumnMapping, load_table_column_mappings},
    row_data::ColumnNames,
    table_resolution::{ResolvedTable, require_data_scope, resolve_visible_table},
};
use crate::error::{database, internal};
use super::{Trigger, save, stale};

pub(super) type Bindings = BTreeMap<String, i64>;
type Changes = BTreeMap<i64, (Option<String>, Option<String>)>;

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
fn references(expr: &ExprKind, fields: &mut BTreeSet<String>, depth: usize) -> Result<(), Status> {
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
        "changed?" | "steel_get_column" | "changed-to?" => {
            if inputs.len() != if head.resolve() == "changed-to?" { 2 } else { 1 } {
                return Err(invalid());
            }
            fields.insert(literal(&inputs[0])?);
        }
        "create-version" | "enum-push" | "boolean-contribute" | "quantity-add"
        | "quantity-subtract" | "steel_related_aggregate" | "steel_related_count_rows"
        | "steel_related_exists" | "has-var?" | "set-precision" | "clear-precision" => return Err(invalid()),
        _ => (),
    }
    for input in inputs {
        references(input, fields, depth + 1)?;
    }
    Ok(())
}

fn validate(engine: &mut Engine, script: &str) -> Result<BTreeSet<String>, Status> {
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
        let mut inputs = BTreeSet::new();
        references(guard, &mut inputs, 0)?;
        if inputs.is_empty() {
            return Err(invalid());
        }
        fields.extend(inputs);
    }
    common::steel::whitelist::validate_script_with_extra_names(
        engine, script, &["changed?", "changed-to?", "create-version"],
    ).map_err(|_| invalid())?;
    Ok(fields)
}

pub(super) fn bind(script: &str, columns: &[TableColumnMapping]) -> Result<Bindings, Status> {
    if script.trim().is_empty() {
        return Ok(Bindings::new());
    }
    let names = ColumnNames::from_mappings(columns)?;
    validate(&mut Engine::new(), script)?.into_iter().map(|alias| {
        let physical = names.physical(&alias)?;
        let field = columns.iter().find(|c| c.physical_name == physical).ok_or_else(invalid)?;
        if field.field_type == FieldType::ChildReference {
            return Err(invalid());
        }
        Ok((alias, field.id))
    }).collect()
}

fn fired(script: &str, bindings: &Bindings, changes: &Changes) -> Result<BTreeSet<String>, Status> {
    use std::sync::{Arc, Mutex, atomic::{AtomicBool, Ordering}};
    let mut values = BTreeMap::new();
    for (column, id) in bindings {
        values.insert(column.clone(), changes.get(id).ok_or_else(invalid)?.clone());
    }
    let mut engine = Engine::new();
    if validate(&mut engine, script)?.iter().ne(bindings.keys()) {
        return Err(invalid());
    }
    steel_decimal::FunctionRegistry::register_all(&mut engine);
    common::steel::money::register(&mut engine);
    let values = Arc::new(values);
    let settled = Arc::new(AtomicBool::new(false));
    let after = settled.clone();
    let transitions = values.clone();
    engine.register_fn("changed-to?", move |column: String, value: String| {
        after.load(Ordering::Relaxed) && transitions.get(&column)
            .is_some_and(|(old, new)| old != new && new.as_ref() == Some(&value))
    });
    let after = settled.clone();
    let changed = values.clone();
    engine.register_fn("changed?", move |column: String| {
        after.load(Ordering::Relaxed) && changed.get(&column).is_some_and(|(old, new)| old != new)
    });
    let after = settled.clone();
    engine.register_fn("steel_get_column", move |column: String| {
        values.get(&column)
            .and_then(|(old, new)| if after.load(Ordering::Relaxed) { new } else { old })
            .map_or(SteelVal::BoolV(false), |v| SteelVal::StringV(v.clone().into()))
    });
    let requests = Arc::new(Mutex::new(BTreeSet::new()));
    let record = requests.clone();
    engine.register_fn("create-version", move |label: String| {
        record.lock().unwrap_or_else(|e| e.into_inner()).insert(label.trim().to_owned())
    });
    let mut run = |final_state| {
        settled.store(final_state, Ordering::Relaxed);
        engine.run_raw_program(script.to_owned()).map_err(|_| invalid())?;
        Ok::<_, Status>(std::mem::take(&mut *requests.lock().map_err(|_| invalid())?))
    };
    let initial = run(false)?;
    let current = run(true)?;
    Ok(current.difference(&initial).cloned().collect())
}

pub(super) async fn evaluate(
    script: String,
    bindings: Bindings,
    changes: Changes,
) -> Result<BTreeSet<String>, Status> {
    tokio::task::spawn_blocking(move || fired(&script, &bindings, &changes))
        .await.map_err(crate::error::internal)?
}

pub(crate) async fn configure(
    db: &PgPool,
    mut input: wire::VersionHook,
    write: bool,
) -> Result<wire::VersionHook, Status> {
    let mut tx = db.begin().await.map_err(database)?;
    let scope = require_data_scope(&mut *tx, &input.profile_name).await?;
    let target = resolve_visible_table(&mut *tx, &input.profile_name, &input.table_name).await?;
    let table = target.table_definition_id;
    if write {
        sqlx::query("SELECT id FROM active_table_definitions WHERE id = $1 FOR UPDATE")
            .bind(table)
            .execute(&mut *tx)
            .await
            .map_err(database)?;
        input.revision = store_hook(&mut tx, scope, table, &mut input).await?;
        tx.commit().await.map_err(database)?;
    } else {
        (input.revision, input.script, input.manual, input.buttons) = sqlx::query_as(
            "SELECT revision, script, manual, buttons FROM record_version_hooks WHERE table_id = $1 AND schema_id = $2",
        ).bind(table).bind(scope).fetch_optional(&mut *tx).await.map_err(database)?.unwrap_or_default();
    }
    Ok(input)
}

pub(crate) async fn store_hook(
    tx: &mut Transaction<'_, Postgres>,
    scope: i64,
    table: i64,
    input: &mut wire::VersionHook,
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
    let bindings = bind(&input.script, &columns)?;
    sqlx::query_scalar(
        "INSERT INTO record_version_hooks (table_id, revision, script, bindings, schema_id, manual, buttons)
         SELECT $1, 1, $2, $3, $4, $5, $6 WHERE $7::bigint = 0 OR EXISTS (
             SELECT 1 FROM record_version_hooks WHERE table_id = $1 AND schema_id = $4 AND revision = $7)
         ON CONFLICT (table_id, schema_id) DO UPDATE SET revision = record_version_hooks.revision + 1,
             script = EXCLUDED.script, bindings = EXCLUDED.bindings, manual = EXCLUDED.manual, buttons = EXCLUDED.buttons
         WHERE record_version_hooks.revision = $7 RETURNING revision",
    ).bind(table).bind(&input.script).bind(Json(bindings)).bind(scope).bind(input.manual)
        .bind(&input.buttons).bind(input.revision).fetch_optional(&mut **tx).await.map_err(database)?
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

pub(crate) async fn finish(
    tx: &mut Transaction<'_, Postgres>,
    actor: Option<Uuid>,
) -> Result<(), Status> {
    let active = sqlx::query_scalar::<_, bool>(
        "SELECT current_setting('kompress.version_events', true) IS NOT DISTINCT FROM 'on'",
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(database)?;
    if !active {
        return Ok(());
    }
    let pending = sqlx::query_as::<_, Pending>(
        "SELECT e.table_id, e.row_id, h.schema_id AS scope, d.schema_id, s.name AS schema_name,
                d.table_name, d.is_global, h.script, h.bindings
         FROM pg_temp.record_version_events e
         JOIN record_version_hooks h ON h.table_id = e.table_id
         JOIN active_table_definitions d ON d.id = e.table_id AND (d.is_global OR d.schema_id = h.schema_id)
         JOIN schemas s ON s.id = d.schema_id
         WHERE h.bindings <> '{}'::jsonb AND e.final_row IS NOT NULL AND COALESCE((e.final_row->>'deleted')::boolean, false) = false
         ORDER BY e.table_id, e.row_id, h.schema_id",
    ).fetch_all(&mut **tx).await.map_err(database)?;
    for event in pending {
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
        let ids = bindings
            .values()
            .copied()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        let entries = sqlx::query_as::<_, (i64, Option<String>, Option<String>)>(
            "SELECT c.id, e.initial ->> c.physical_name, e.final_row ->> c.physical_name
             FROM pg_temp.record_version_events e
             JOIN table_definition_columns c ON c.table_definition_id = e.table_id
             WHERE e.table_id = $1 AND e.row_id = $2 AND c.id = ANY($3)",
        )
        .bind(table)
        .bind(row)
        .bind(&ids)
        .fetch_all(&mut **tx)
        .await
        .map_err(database)?;
        // An unrelated edit should never start a Steel engine.
        if entries.len() == ids.len() && entries.iter().all(|(_, before, after)| before == after) {
            continue;
        }
        let changes = entries
            .into_iter()
            .map(|(id, old, new)| (id, (old, new)))
            .collect::<BTreeMap<_, _>>();
        let target = ResolvedTable {
            schema_id,
            schema_name,
            table_definition_id: table,
            table_name,
            is_global,
        };
        for name in evaluate(script, bindings, changes).await? {
            save(
                tx,
                scope,
                &target,
                row,
                &name,
                actor.unwrap_or_else(Uuid::nil),
                Trigger::Event,
            )
            .await?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_final_transition_requests_a_version() {
        let code = r#"(when (changed-to? "Stav" "k") (create-version "Confirmed"))"#;
        let bindings = Bindings::from([("Stav".into(), 17)]);
        for (old, new, count) in [("v", "k", 1), ("k", "k", 0), ("k", "v", 0)] {
            let rows = BTreeMap::from([(17, (Some(old.into()), Some(new.into())))]);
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
            (1, (None, Some("ok".into()))),
            (2, (None, Some("order".into()))),
        ]);
        assert_eq!(
            fired(code, &bindings, &changes).unwrap(),
            BTreeSet::from(["Issued".into()])
        );
        changes.insert(1, (Some("ok".into()), Some("ok".into())));
        assert!(
            fired(code, &bindings, &changes)
                .unwrap()
                .is_empty()
        );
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
            assert!(validate(&mut Engine::new(), code).is_err());
        }
    }
}
