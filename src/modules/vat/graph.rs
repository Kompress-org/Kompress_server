//! What a document's VAT depends on, so that a change is noticed wherever it is made.
use super::*;
use crate::catalog::shared::table_source::{self, quote};
use common::proto::kompress::table_definition::LinkMode;
use configuration::Family;
use sqlx::AssertSqlSafe;
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};

pub(super) const INPUTS: [Role; 7] = [
    Role::Date,
    Role::DateFallback,
    Role::Currency,
    Role::Owner,
    Role::Amount,
    Role::Rate,
    Role::Category,
];
pub(super) const OUTPUTS: [Role; 12] = [
    Role::Net,
    Role::Tax,
    Role::Gross,
    Role::LineTotal,
    Role::Payable,
    Role::SummaryOwner,
    Role::SummaryCategory,
    Role::SummaryRate,
    Role::Base,
    Role::Vat,
    Role::Reason,
    Role::ReasonCode,
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Dependency {
    /// Another column of the same row.
    Row(i64),
    /// A column of the linked row, read as it is now.
    Live { link: i64, column: i64 },
    /// Read once and stored with the row. A later change arrives as a write of this row.
    Saved(i64),
}
impl Dependency {
    fn column(self) -> i64 {
        match self {
            Self::Row(column) | Self::Live { column, .. } | Self::Saved(column) => column,
        }
    }
}

type Edges = HashMap<i64, Vec<Dependency>>;

async fn load(tx: Tx<'_, '_>, columns: &[i64], edges: &mut Edges) -> Result<(), Status> {
    for column in columns {
        edges.entry(*column).or_default();
    }
    // Module tables without saved versions show a COPIED value as it is now.
    let projections: Vec<(i64, i64, i64, bool)> = sqlx::query_as(
        "SELECT p.output_column_id, p.link_column_id, p.source_column_id,
                p.mode = $2 OR EXISTS (SELECT 1 FROM table_storage_bindings WHERE table_definition_id = source.table_definition_id)
         FROM table_definition_link_projections p JOIN table_definition_columns source ON source.id = p.source_column_id
         WHERE p.output_column_id = ANY($1)",
    )
    .bind(columns)
    .bind(LinkMode::Lookup as i16)
    .fetch_all(&mut **tx)
    .await
    .map_err(internal)?;
    // An aggregate that names no column still depends on the rows it counts.
    let scripts: Vec<(i64, i64, Option<i64>, Option<i16>, bool)> = sqlx::query_as(
        "SELECT output.id, input.id, link.column_id, link.mode, d.dependency_type = 'related_aggregate'
         FROM table_definition_columns output
         JOIN table_scripts s ON s.table_definitions_id = output.table_definition_id AND s.target_column = output.physical_name
         JOIN script_dependencies d ON d.script_id = s.id AND d.dependency_type <> 'quantity_effect'
         JOIN table_definition_columns input ON input.table_definition_id = d.target_table_id
           AND (input.physical_name = d.context_info->>'column'
             OR (d.context_info->>'column' IS NULL AND EXISTS (SELECT 1 FROM vat_documents WHERE summary = d.target_table_id)))
         LEFT JOIN table_definition_links link ON link.column_id = d.link_column_id
         WHERE output.id = ANY($1) AND input.id <> output.id AND input.child_link_column_id IS NULL",
    )
    .bind(columns)
    .fetch_all(&mut **tx)
    .await
    .map_err(internal)?;
    let saved: Vec<(i64, i64)> = sqlx::query_as(
        "SELECT converted_column_id, input FROM table_definition_conversions
         CROSS JOIN LATERAL (VALUES (amount_column_id), (date_column_id)) used(input)
         WHERE converted_column_id = ANY($1)
         UNION
         SELECT target_column_id, input FROM table_definition_ledger_postings
         CROSS JOIN LATERAL (VALUES (source_column_id), (link_column_id), (date_column_id)) used(input)
         WHERE target_column_id = ANY($1) AND input IS NOT NULL
         UNION
         SELECT target.id, output.id FROM table_definition_columns target
         JOIN script_dependencies d ON d.target_table_id = target.table_definition_id AND d.dependency_type = 'quantity_effect'
           AND d.context_info->>'column' = target.physical_name
         JOIN table_scripts s ON s.id = d.script_id
         JOIN table_definition_columns output ON output.table_definition_id = s.table_definitions_id AND output.physical_name = s.target_column
         WHERE target.id = ANY($1) AND output.id <> target.id
         UNION
         SELECT output.column_id, input.column_id FROM vat_columns output
         JOIN vat_columns input ON input.header = output.header AND input.role = ANY($3)
         WHERE output.column_id = ANY($1) AND output.role = ANY($2)",
    )
    .bind(columns)
    .bind(OUTPUTS.map(|role| role as i32).as_slice())
    .bind(INPUTS.map(|role| role as i32).as_slice())
    .fetch_all(&mut **tx)
    .await
    .map_err(internal)?;
    for (output, link, column, live) in projections {
        let value = if live { Dependency::Live { link, column } } else { Dependency::Saved(column) };
        edges.entry(output).or_default().extend([Dependency::Row(link), value]);
    }
    for (output, column, link, mode, aggregate) in scripts {
        let inputs = edges.entry(output).or_default();
        match link {
            _ if aggregate => inputs.push(Dependency::Saved(column)),
            None => inputs.push(Dependency::Row(column)),
            Some(link) if mode == Some(LinkMode::Lookup as i16) => {
                inputs.extend([Dependency::Row(link), Dependency::Live { link, column }]);
            }
            Some(link) => inputs.extend([Dependency::Row(link), Dependency::Saved(column)]),
        }
    }
    for (output, column) in saved {
        edges.entry(output).or_default().push(Dependency::Saved(column));
    }
    Ok(())
}

async fn load_from(tx: Tx<'_, '_>, columns: &[i64], edges: &mut Edges) -> Result<(), Status> {
    let mut level = columns.iter().copied().filter(|id| !edges.contains_key(id)).collect::<Vec<_>>();
    while !level.is_empty() {
        load(tx, &level, edges).await?;
        level = edges.values().flatten().map(|d| d.column()).filter(|id| !edges.contains_key(id))
            .collect::<BTreeSet<_>>().into_iter().collect();
    }
    Ok(())
}

/// Values that are posted when a document is saved, before it has lines, or from summary rows,
/// which come and go without a save of their own. None may read a total. A ledger posting
/// declared on the document itself is not listed: it follows the totals.
async fn postings(tx: Tx<'_, '_>, family: &Family) -> Result<Vec<i64>, Status> {
    sqlx::query_scalar(
        "SELECT c.id FROM table_accounting_definitions a JOIN table_definition_columns c ON c.table_definition_id = a.table_definition_id
           AND c.physical_name IN (a.debit_physical_column, a.credit_physical_column)
         WHERE a.table_definition_id IN ($1, $2)
         UNION
         SELECT p.source_column_id FROM table_definition_ledger_postings p
         JOIN table_definition_columns c ON c.id = p.source_column_id WHERE c.table_definition_id = $2
         UNION
         SELECT c.id FROM table_scripts s JOIN script_dependencies d ON d.script_id = s.id AND d.dependency_type = 'quantity_effect'
         JOIN table_definition_columns c ON c.table_definition_id = s.table_definitions_id AND c.physical_name = s.target_column
         WHERE s.table_definitions_id IN ($1, $2)
         ORDER BY 1",
    )
    .bind(family.header)
    .bind(family.summary)
    .fetch_all(&mut **tx)
    .await
    .map_err(internal)
}

/// The columns to watch, each marked when live values are read through it as a link.
pub(super) fn watched(roots: &[i64], edges: &Edges) -> BTreeMap<i64, bool> {
    let mut found = roots.iter().map(|&column| (column, false)).collect::<BTreeMap<_, _>>();
    let mut queue = VecDeque::from_iter(roots.iter().copied());
    while let Some(column) = queue.pop_front() {
        for &dependency in edges.get(&column).into_iter().flatten() {
            if matches!(dependency, Dependency::Saved(_)) {
                continue;
            }
            if let std::collections::btree_map::Entry::Vacant(slot) = found.entry(dependency.column()) {
                slot.insert(false);
                queue.push_back(dependency.column());
            }
            if let Dependency::Live { link, .. } = dependency {
                if found.insert(link, true).is_none() {
                    queue.push_back(link);
                }
            }
        }
    }
    found
}

/// The input and the total it depends on, if there is such a pair.
pub(super) fn cycle(roots: &[i64], outputs: &BTreeSet<i64>, edges: &Edges) -> Option<(i64, i64)> {
    roots.iter().find_map(|&root| {
        let mut seen = BTreeSet::from([root]);
        let mut queue = vec![root];
        while let Some(column) = queue.pop() {
            if outputs.contains(&column) {
                return Some((root, column));
            }
            for next in edges.get(&column).into_iter().flatten().map(|d| d.column()) {
                if seen.insert(next) {
                    queue.push(next);
                }
            }
        }
        None
    })
}

async fn column_name(tx: Tx<'_, '_>, column: i64) -> Result<String, Status> {
    sqlx::query_scalar(
        "SELECT t.table_name || '.' || c.display_name FROM table_definition_columns c
         JOIN table_definitions t ON t.id = c.table_definition_id WHERE c.id = $1",
    )
    .bind(column)
    .fetch_one(&mut **tx)
    .await
    .map_err(internal)
}

/// Reads the current definitions and stores what to watch. Returns whether that changed.
pub(super) async fn watch(tx: Tx<'_, '_>, family: &Family) -> Result<bool, Status> {
    let bound: Vec<(i32, i64)> = sqlx::query_as("SELECT role, column_id FROM vat_columns WHERE header = $1 ORDER BY role")
        .bind(family.header)
        .fetch_all(&mut **tx)
        .await
        .map_err(internal)?;
    let of = |roles: &[Role]| {
        bound.iter().filter(|(role, _)| roles.iter().any(|r| *r as i32 == *role)).map(|(_, id)| *id).collect::<Vec<_>>()
    };
    let (roots, outputs) = (of(&INPUTS), of(&OUTPUTS).into_iter().collect());
    let mut edges = Edges::new();
    load_from(tx, &roots, &mut edges).await?;
    let postings = postings(tx, family).await?;
    load_from(tx, &postings, &mut edges).await?;
    for (key, columns) in [("server-vat-cycle", &roots), ("server-vat-posting", &postings)] {
        if let Some((column, output)) = cycle(columns, &outputs, &edges) {
            return Err(crate::i18n::status_args(
                Code::FailedPrecondition,
                key,
                &[("column", column_name(tx, column).await?), ("total", column_name(tx, output).await?)],
            ));
        }
    }
    let watches = watched(&roots, &edges);
    let stored: Vec<(i64, bool)> =
        sqlx::query_as("SELECT column_id, live_link FROM vat_watches WHERE header = $1 ORDER BY column_id")
            .bind(family.header)
            .fetch_all(&mut **tx)
            .await
            .map_err(internal)?;
    if stored.into_iter().collect::<BTreeMap<_, _>>() == watches {
        return Ok(false);
    }
    let (columns, live): (Vec<i64>, Vec<bool>) = watches.into_iter().unzip();
    // A writer holds its definition FOR SHARE, so none is still running without the new watch.
    sqlx::query(
        "SELECT id FROM table_definitions WHERE id IN (SELECT table_definition_id FROM table_definition_columns WHERE id = ANY($1))
         ORDER BY id FOR NO KEY UPDATE",
    )
    .bind(&columns)
    .execute(&mut **tx)
    .await
    .map_err(internal)?;
    sqlx::query("DELETE FROM vat_watches WHERE header = $1")
        .bind(family.header)
        .execute(&mut **tx)
        .await
        .map_err(internal)?;
    sqlx::query(
        "INSERT INTO vat_watches (header, table_id, column_id, live_link)
         SELECT $1, c.table_definition_id, c.id, watched.live FROM UNNEST($2::bigint[], $3::boolean[]) watched(id, live)
         JOIN table_definition_columns c ON c.id = watched.id",
    )
    .bind(family.header)
    .bind(&columns)
    .bind(&live)
    .execute(&mut **tx)
    .await
    .map_err(internal)?;
    Ok(true)
}

/// Attaches the marking trigger to watched tables and rates tables and removes it from the others.
pub(super) async fn sync_triggers(tx: Tx<'_, '_>) -> Result<(), Status> {
    let unused: Vec<(String, String)> = sqlx::query_as(
        "SELECT tgrelid::regclass::text, tgname::text FROM pg_trigger
         WHERE tgfoid = 'public.vat_mark_row'::regproc
           AND NOT EXISTS (SELECT 1 FROM vat_watches WHERE 'vat_mark_' || table_id = tgname::text)
           AND NOT EXISTS (SELECT 1 FROM vat_documents WHERE 'vat_mark_' || rates = tgname::text)",
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(internal)?;
    for (relation, name) in unused {
        sqlx::query(AssertSqlSafe(format!("DROP TRIGGER {} ON {relation}", quote(&name))))
            .execute(&mut **tx)
            .await
            .map_err(internal)?;
    }
    let missing: Vec<i64> = sqlx::query_scalar(
        "SELECT table_id FROM (SELECT table_id FROM vat_watches UNION SELECT rates FROM vat_documents) marked
         WHERE NOT EXISTS (SELECT 1 FROM pg_trigger WHERE tgfoid = 'public.vat_mark_row'::regproc AND tgname::text = 'vat_mark_' || table_id)
         ORDER BY table_id",
    )
    .fetch_all(&mut **tx)
    .await
    .map_err(internal)?;
    for table in missing {
        let source = table_source::load(&mut **tx, table).await?;
        sqlx::query(AssertSqlSafe(format!(
            "CREATE TRIGGER vat_mark_{table} AFTER INSERT OR UPDATE OR DELETE ON {}
             FOR EACH ROW EXECUTE FUNCTION public.vat_mark_row('{table}')",
            source.physical_relation()
        )))
        .execute(&mut **tx)
        .await
        .map_err(internal)?;
    }
    Ok(())
}

/// A script or link can change which values VAT reads without writing a row.
pub(super) async fn refresh(tx: Tx<'_, '_>) -> Result<(), Status> {
    let families = configuration::everywhere(tx).await?;
    if families.is_empty() {
        return Ok(());
    }
    let mut changed = false;
    for family in &families {
        if !watch(tx, family).await? {
            continue;
        }
        changed = true;
        let header = table_source::load(&mut **tx, family.header).await?;
        sqlx::query(AssertSqlSafe(format!(
            "SELECT vat_mark($1, id, FALSE) FROM {} WHERE NOT deleted",
            header.physical_relation()
        )))
        .bind(family.header)
        .execute(&mut **tx)
        .await
        .map_err(internal)?;
    }
    if changed { sync_triggers(tx).await? }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    // 1 amount, 2 link, 3 linked price, 4 total, 5 the linked row's own link, 6 price behind it
    fn edges(list: &[(i64, Dependency)]) -> Edges {
        let mut edges = Edges::new();
        for (output, dependency) in list {
            edges.entry(*output).or_default().push(*dependency);
        }
        edges
    }

    #[test]
    fn live_links_are_followed_over_several_hops() {
        let edges = edges(&[
            (1, Dependency::Row(2)),
            (1, Dependency::Live { link: 2, column: 3 }),
            (3, Dependency::Row(5)),
            (3, Dependency::Live { link: 5, column: 6 }),
        ]);
        assert_eq!(watched(&[1], &edges), BTreeMap::from([(1, false), (2, true), (3, false), (5, true), (6, false)]));
    }

    #[test]
    fn a_saved_value_is_not_watched_at_its_source_but_still_closes_a_cycle() {
        let edges = edges(&[(1, Dependency::Row(2)), (1, Dependency::Saved(3)), (3, Dependency::Row(4))]);
        assert_eq!(watched(&[1], &edges), BTreeMap::from([(1, false), (2, false)]));
        assert_eq!(cycle(&[1], &BTreeSet::from([4]), &edges), Some((1, 4)));
        assert_eq!(cycle(&[1], &BTreeSet::from([6]), &edges), None);
    }

    #[test]
    fn a_link_found_before_its_live_use_is_still_marked_live() {
        let edges = edges(&[(1, Dependency::Live { link: 2, column: 3 })]);
        assert_eq!(watched(&[2, 1], &edges)[&2], true);
    }
}
