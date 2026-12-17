//! Duplicate a record and its owned rows. A preview performs reads only.
//! Confirmation repeats the plan under the same locks and runs every insert
//! through the normal write pipeline in a single serializable transaction.
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};

use common::field_type::FieldType;
use common::proto::kompress::table_definition::{ColumnDefinition, LinkMode};
use common::proto::kompress::tables_data::{
    DuplicateSourceRow, DuplicateValueChange, RecordDuplicateRequest, RecordDuplicateResponse,
};
use sha2::{Digest, Sha256};
use sqlx::{Postgres, Row, Transaction};
use tokio::sync::mpsc;
use tonic::{Code, Status};
use uuid::Uuid;

use crate::auth::rbac::{self, action};
use crate::catalog::shared::cell::{Cell, request_cells};
use crate::catalog::shared::column_mapping::load_table_column_mappings;
use crate::catalog::shared::link_paths::{LinkDisplayCache, row_links};
use crate::catalog::shared::row_data::{
    ColumnNames, PhysicalRow, physical_column_definitions, read_stored_row, stored_row_select,
};
use crate::catalog::shared::table_resolution::{require_data_scope, resolve_visible_table};
use crate::catalog::shared::table_source::{self, quote};
use crate::db::DatabaseContext;
use crate::error::internal;
use crate::search::{IndexCommand, IndexCommandData, notify_indexer};
use crate::table_definition::managed_table::ManagedTableKind;
use crate::table_definition::models::{ColumnDeclaration, is_ledger_backed, parse_link_mode};
use crate::tables_data::grpc::UserTablePreferences;
use crate::tables_data::row_locks::owned_child_links;

use super::computed_value::ComputedValues;
use super::link_projections::{self, LinkWrites};
use super::post_table_data::{IncomingRow, TransactionalInsert, insert_row_in_transaction};

const MAX_ROWS: usize = 1_000;

fn stale() -> Status {
    crate::i18n::status(Code::FailedPrecondition, "server-duplicate-stale")
}

fn unsupported() -> Status {
    crate::i18n::status(Code::FailedPrecondition, "server-duplicate-unsupported")
}

/// The server reads these from the original row inside the transaction.
/// Never accept an arbitrary historical pin or projected value from a caller.
#[derive(Default)]
pub(crate) struct OriginalTerms {
    // Version column -> (link column, original id, version).
    versions: HashMap<String, (String, i64, i64)>,
    // Projection column -> (root version column, original projected value).
    values: HashMap<String, (String, Cell)>,
}

impl OriginalTerms {
    pub(super) fn apply(&self, data: &PhysicalRow<Cell>, writes: &mut LinkWrites) {
        let retained = |column: &str| {
            self.versions.get(column).and_then(|(link, id, version)| {
                (data.get(link).and_then(Cell::link_id) == Some(*id)).then_some(*version)
            })
        };
        for (column, version) in &mut writes.versions {
            if let Some(original) = retained(column) {
                *version = Some(original);
            }
        }
        for projection in &mut writes.projections {
            if let Some((column, value)) = self.values.get(&projection.output_physical_name)
                && retained(column).is_some()
            {
                projection.cell = value.clone();
            }
        }
    }
}

struct PlannedRow {
    original_id: i64,
    table_name: String,
    // The parent's index in the insertion order and the physical owner column.
    owner: Option<(usize, String)>,
    data: PhysicalRow<Cell>,
    terms: OriginalTerms,
}

struct Selection {
    table_id: i64,
    // Parent ids mapped to their positions in the insertion order.
    parent: Option<(String, BTreeMap<i64, usize>)>,
}

struct Plan {
    rows: Vec<PlannedRow>,
    preview: RecordDuplicateResponse,
}

/// For a chain of projected links, the physical pin is on the first stored
/// link. Traverse columns only, so a table referencing itself is harmless.
fn copied_roots(
    projections: &HashMap<String, (String, LinkMode)>,
) -> Result<HashMap<String, String>, Status> {
    let mut roots = HashMap::new();
    for (output, (link, mode)) in projections {
        if *mode != LinkMode::Copied {
            continue;
        }
        let mut current = link;
        let mut seen = HashSet::new();
        while let Some((parent, _)) = projections.get(current) {
            if !seen.insert(current) {
                return Err(unsupported());
            }
            current = parent;
        }
        roots.insert(output.clone(), current.clone());
    }
    Ok(roots)
}

fn payload_hash(request: &RecordDuplicateRequest, actor: Uuid) -> Result<Vec<u8>, Status> {
    // Protobuf map order is unspecified. A retry or confirmation may arrive
    // with an identical draft in a different wire order.
    let fields = request.data.iter().collect::<BTreeMap<_, _>>();
    let bytes = serde_json::to_vec(&(
        "duplicate-record", actor, &request.profile_name, &request.table_name,
        request.id, request.expected_revision, fields,
    )).map_err(internal)?;
    Ok(Sha256::digest(bytes).to_vec())
}

async fn plan(
    tx: &mut Transaction<'_, Postgres>,
    request: &RecordDuplicateRequest,
    role: &str,
    root_id: i64,
    schema_id: i64,
    payload: &[u8],
) -> Result<Plan, Status> {
    let mut digest = Sha256::new();
    digest.update(payload);
    let mut rows = Vec::new();
    let mut preview = RecordDuplicateResponse::default();
    let mut queue = VecDeque::from([Selection { table_id: root_id, parent: None }]);
    let mut visited = HashSet::new();
    while let Some(Selection { table_id, parent }) = queue.pop_front() {
        if !visited.insert(table_id) {
            return Err(crate::table_definition::lifecycle_policy::invalid_owner());
        }
        for permission in [action::READ, action::INSERT] {
            rbac::authorize_catalogue_on(tx, role, table_id, permission).await?;
        }
        let (kind, revision, stored): (ManagedTableKind, i64, serde_json::Value) = sqlx::query_as(
            "SELECT table_kind, row_revision, columns FROM table_definitions
             WHERE id = $1 AND schema_id = $2 AND NOT deleted FOR SHARE",
        ).bind(table_id).bind(schema_id).fetch_one(&mut **tx).await.map_err(internal)?;
        let source = table_source::load(&mut **tx, table_id).await?;
        if source.storage.is_some() || kind != ManagedTableKind::Dynamic {
            return Err(unsupported());
        }
        digest.update(serde_json::to_vec(&(table_id, revision)).map_err(internal)?);
        let (selector, ids) = match &parent {
            Some((column, indices)) => (quote(column), indices.keys().copied().collect::<Vec<_>>()),
            None => ("id".to_string(), vec![request.id]),
        };
        // The parent lock serializes changes of membership, including moves.
        // Lock physical rows separately from reading their projected values.
        let membership: Vec<(i64, i64, i64)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT id, row_revision, {selector} FROM {}
             WHERE {selector} = ANY($1) AND NOT deleted AND {}
             ORDER BY id LIMIT $2 FOR SHARE",
            source.physical_relation(), source.scope_predicate(),
        )))
        .bind(&ids).bind((MAX_ROWS - rows.len() + 1) as i64)
        .fetch_all(&mut **tx).await.map_err(internal)?;
        if rows.len() + membership.len() > MAX_ROWS {
            return Err(crate::i18n::status_args(Code::ResourceExhausted, "server-duplicate-limit",
                &[("limit", MAX_ROWS.to_string())]));
        }
        if parent.is_none() && membership.first().map(|(_, rev, _)| *rev) != Some(request.expected_revision) {
            return Err(stale());
        }
        if membership.is_empty() {
            continue;
        }
        digest.update(serde_json::to_vec(&membership).map_err(internal)?);

        let stored: Vec<ColumnDefinition> = serde_json::from_value(stored).map_err(internal)?;
        let columns = load_table_column_mappings(&mut **tx, table_id, &stored).await.map_err(internal)?;
        let names = ColumnNames::from_mappings(&columns)?;
        let visible = crate::capabilities::for_table_on(tx, table_id).await?
            .column_visibility(&source.relation, &columns)?;
        let scripts: HashSet<String> = sqlx::query_scalar(
            "SELECT target_column FROM table_scripts WHERE table_definitions_id = $1",
        ).bind(table_id).fetch_all(&mut **tx).await.map_err(internal)?.into_iter().collect();
        let projection_rows: Vec<(String, String, i16)> = sqlx::query_as(
            "SELECT output.physical_name, link.physical_name, projection.mode
             FROM table_definition_link_projections projection
             JOIN table_definition_columns output ON output.id = projection.output_column_id
             JOIN table_definition_columns link ON link.id = projection.link_column_id
             WHERE output.table_definition_id = $1",
        ).bind(table_id).fetch_all(&mut **tx).await.map_err(internal)?;
        let projections = projection_rows.into_iter()
            .map(|(output, link, mode)| Ok((output, (link, parse_link_mode(mode)?))))
            .collect::<Result<HashMap<_, _>, Status>>()?;
        let copied = copied_roots(&projections)?;
        let links = row_links(tx, table_id).await?;
        let mut editable = HashSet::new();
        let mut types = HashMap::new();
        let mut unique = HashSet::new();
        for column in physical_column_definitions(&stored, &columns)? {
            let column = ColumnDeclaration::from_request(column)?;
            let name = &column.name;
            if common::system_column::is_system_column(name) || scripts.contains(name)
                || is_ledger_backed(&column) || projections.contains_key(name)
            {
                continue;
            }
            let mapping = columns.iter().find(|c| &c.physical_name == name).ok_or_else(unsupported)?;
            if mapping.generated_from_physical_column.is_some() && !mapping.field_type.is_currency() {
                continue;
            }
            if !visible.is_visible(&mapping.display_name) {
                return Err(crate::i18n::status(Code::PermissionDenied, "server-duplicate-hidden"));
            }
            if column.unique {
                unique.insert(name.clone());
            }
            editable.insert(name.clone());
            types.insert(name.clone(), mapping.field_type.clone());
        }
        let mut pin_columns = BTreeMap::new();
        for mapping in &columns {
            let name = &mapping.physical_name;
            if copied.contains_key(name) {
                if !visible.is_visible(&mapping.display_name) {
                    return Err(crate::i18n::status(Code::PermissionDenied, "server-duplicate-hidden"));
                }
                types.insert(name.clone(), mapping.field_type.clone());
            }
            if editable.contains(name) && let Some(link) = links.get(&mapping.id)
                && (link.mode == LinkMode::Copied || copied.values().any(|root| root == name))
            {
                pin_columns.insert(name.clone(), link.version_column.clone());
                types.insert(link.version_column.clone(), FieldType::BigInt);
            }
        }
        let required = types.keys().cloned().chain(["id".to_owned()]).collect::<HashSet<_>>();
        let (select, _) = stored_row_select(tx, table_id, &required, &types, &columns, "live.").await?;
        let ids = membership.iter().map(|(id, _, _)| *id).collect::<Vec<_>>();
        let overrides = link_projections::overridable_values(tx, table_id).await?;
        let stored_copies = link_projections::stored_copies(tx, table_id, &overrides, &ids).await?;
        let live_rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {select} FROM {} live WHERE id = ANY($1) AND NOT deleted ORDER BY id",
            source.read_sql(),
        ))).bind(&ids).fetch_all(&mut **tx).await.map_err(internal)?;
        if live_rows.len() != membership.len() {
            return Err(stale());
        }
        let mut indices = BTreeMap::new();
        for (row, (id, _, parent_id)) in live_rows.into_iter().zip(membership) {
            if row.try_get::<i64, _>("id").map_err(internal)? != id {
                return Err(stale());
            }
            let owner = match &parent {
                Some((column, indices)) => Some((*indices.get(&parent_id).ok_or_else(stale)?, column.clone())),
                None => None,
            };
            let original = read_stored_row(&row, &required, &types, &columns)?;
            let mut data = original.clone();
            // Editable unique keys must come from the draft. A child's unique
            // owner key is remapped to the new parent below.
            data.retain(|column, _| editable.contains(column) && !unique.contains(column));
            if parent.is_none() {
                let supplied = PhysicalRow::from_public(request_cells(request.data.clone())?, &names, &[])?;
                for (column, value) in supplied.into_inner() {
                    if !editable.contains(&column) {
                        return Err(crate::i18n::status_args(Code::InvalidArgument, "server-duplicate-input",
                            &[("column", names.alias(&column)?.to_owned())]));
                    }
                    data.insert(column, value);
                }
            }

            // The new parent does not exist until confirmation. Its own
            // projections are resolved from that insert, never from the
            // source (which may itself be retired).
            if let Some((_, column)) = &owner {
                data.remove(column);
            }
            let latest = link_projections::resolve_writes(tx, table_id, &data, None).await?;
            let mut live_versions = latest.versions.clone();
            live_versions.sort();
            digest.update(serde_json::to_vec(&live_versions).map_err(internal)?);
            let mut terms = OriginalTerms::default();
            let mut changes = Vec::new();
            for (name, version_column) in &pin_columns {
                // A remapped parent and an explicitly changed reference both
                // have to resolve their own terms, never those of the old id.
                if owner.as_ref().is_some_and(|(_, column)| column == name) {
                    continue;
                }
                let Some(old_id) = original.get(name).and_then(Cell::link_id) else { continue };
                if data.get(name).and_then(Cell::link_id) != Some(old_id) {
                    continue;
                }
                if let Some(Cell::Integer(version)) = original.get(version_column) {
                    terms.versions.insert(version_column.clone(), (name.clone(), old_id, *version));
                }
            }
            for projection in &latest.projections {
                let output = &projection.output_physical_name;
                let Some(root_link) = copied.get(output) else { continue };
                let Some(version_column) = pin_columns.get(root_link) else { continue };
                let Some(old) = original.get(output) else { continue };
                let value = &projection.cell;
                digest.update(serde_json::to_vec(&(output, old.to_proto(), value.to_proto())).map_err(internal)?);
                if !terms.versions.contains_key(version_column) {
                    continue;
                }
                if !old.same_value(value) {
                    let mapping = columns.iter().find(|c| c.physical_name == *output).ok_or_else(unsupported)?;
                    changes.push(DuplicateValueChange {
                        column: mapping.display_name.clone(),
                        field_type: mapping.field_type.to_string(),
                        before: (!old.is_empty()).then(|| old.to_string()),
                        after: (!value.is_empty()).then(|| value.to_string()),
                    });
                }
                let mut copied_value = old;
                if let Some(override_value) = stored_copies.get(&id).and_then(|values| values.get(output)) {
                    copied_value = &override_value.copied;
                    if !request.refresh_copied && !override_value.stored.is_empty() {
                        data.insert(output.clone(), override_value.stored.clone());
                    }
                }
                terms.values.insert(output.clone(), (version_column.clone(), copied_value.clone()));
            }
            indices.insert(id, rows.len());
            preview.rows.push(DuplicateSourceRow {
                table_name: source.relation.clone(), id, changes,
            });
            rows.push(PlannedRow {
                original_id: id, table_name: source.relation.clone(), owner, data, terms,
            });
        }
        for (child, _, owner) in owned_child_links(tx, table_id, schema_id).await? {
            queue.push_back(Selection { table_id: child, parent: Some((owner, indices.clone())) });
        }
    }
    preview.preview_token = format!("{:x}", digest.finalize());
    Ok(Plan { rows, preview })
}

/// A retry must identify the same tree, draft and choice. Use the existing
/// insert key registry so a lost response never inserts a second order.
async fn reserve(
    tx: &mut Transaction<'_, Postgres>,
    actor: Uuid,
    key: Uuid,
    payload: &[u8],
    request: &RecordDuplicateRequest,
) -> Result<Option<i64>, Status> {
    let mut hash = Sha256::new();
    hash.update(payload);
    hash.update([u8::from(request.refresh_copied)]);
    hash.update(request.preview_token.as_bytes());
    let hash = hash.finalize().to_vec();
    let reserved = sqlx::query(
        "INSERT INTO table_data_post_idempotency
            (actor_id, idempotency_key, profile_name, table_name, request_hash)
         VALUES ($1, $2, $3, $4, $5) ON CONFLICT (actor_id, idempotency_key) DO NOTHING",
    ).bind(actor).bind(key).bind(&request.profile_name).bind(&request.table_name).bind(&hash)
        .execute(&mut **tx).await.map_err(internal)?;
    if reserved.rows_affected() == 1 {
        return Ok(None);
    }
    let prior: (Vec<u8>, Option<i64>) = sqlx::query_as(
        "SELECT request_hash, inserted_id FROM table_data_post_idempotency
         WHERE actor_id = $1 AND idempotency_key = $2",
    ).bind(actor).bind(key).fetch_one(&mut **tx).await.map_err(internal)?;
    if prior.0 != hash {
        return Err(crate::i18n::status(Code::FailedPrecondition, "server-d186595a99cf"));
    }
    prior.1.map(Some).ok_or_else(stale)
}

pub(crate) async fn duplicate(
    db: &DatabaseContext,
    request: RecordDuplicateRequest,
    actor: Uuid,
    role: &str,
    preferences: &UserTablePreferences,
    indexer: &mpsc::Sender<IndexCommand>,
    operation: Option<Uuid>,
) -> Result<RecordDuplicateResponse, Status> {
    if request.id < 1 || request.expected_revision < 1 || operation.is_some() == request.preview_token.is_empty() {
        return Err(stale());
    }
    let _plans = crate::catalog::shared::read_plan_cache::read(db).await;
    let payload = payload_hash(&request, actor)?;
    let mut tx = db.begin().await.map_err(internal)?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")
        .execute(&mut *tx).await.map_err(internal)?;
    require_data_scope(&mut *tx, &request.profile_name).await?;
    let root = resolve_visible_table(&mut *tx, &request.profile_name, &request.table_name).await?;
    if let Some(key) = operation {
        for permission in [action::READ, action::INSERT] {
            rbac::authorize_catalogue_on(&mut tx, role, root.table_definition_id, permission).await?;
        }
        if let Some(new_id) = reserve(&mut tx, actor, key, &payload, &request).await? {
            return Ok(RecordDuplicateResponse { new_id, ..Default::default() });
        }
    }
    let Plan { rows, mut preview } = plan(
        &mut tx, &request, role, root.table_definition_id, root.schema_id, &payload,
    ).await?;
    let Some(key) = operation else {
        tx.rollback().await.map_err(internal)?;
        return Ok(preview);
    };
    if preview.preview_token != request.preview_token {
        return Err(stale());
    }

    let mut written = Vec::with_capacity(rows.len());
    let mut ids = Vec::with_capacity(rows.len());
    let mut cache = LinkDisplayCache::default();
    for mut item in rows {
        if let Some((parent, column)) = item.owner {
            let id = *ids.get(parent).ok_or_else(stale)?;
            item.data.insert(column, Cell::Link { id, version: None });
        }
        let row = if request.refresh_copied {
            IncomingRow::Physical(item.data)
        } else {
            IncomingRow::Duplicate { data: item.data, original_id: item.original_id, terms: item.terms }
        };
        let inserted = insert_row_in_transaction(
            db, &mut tx, TransactionalInsert {
                profile_name: request.profile_name.clone(),
                table_name: item.table_name.clone(),
                row,
                computed: ComputedValues::Server,
                actor,
                user_timezone: preferences.timezone.clone(),
                phone_country: Some(preferences.phone_country.clone()),
            },
            indexer, &mut cache,
        ).await?;
        if ids.is_empty() {
            preview.new_id = inserted.inserted_id;
            sqlx::query(
                "UPDATE table_data_post_idempotency SET inserted_id = $3, row_revision = $4
                 WHERE actor_id = $1 AND idempotency_key = $2",
            ).bind(actor).bind(key).bind(inserted.inserted_id).bind(inserted.row_revision)
                .execute(&mut *tx).await.map_err(internal)?;
        }
        ids.push(inserted.inserted_id);
        written.push(IndexCommand::AddOrUpdate(IndexCommandData {
            profile_name: request.profile_name.clone(),
            table_name: item.table_name,
            row_id: inserted.inserted_id,
        }));
    }
    tx.commit().await.map_err(internal)?;
    for command in written {
        notify_indexer(indexer, command);
    }
    Ok(preview)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn copied_fields_inherit_the_first_stored_link_but_lookups_stay_live() {
        let edges = HashMap::from([
            ("address".into(), ("supplier".into(), LinkMode::Lookup)),
            ("city".into(), ("address".into(), LinkMode::Copied)),
            ("postcode".into(), ("address".into(), LinkMode::Lookup)),
        ]);
        assert_eq!(copied_roots(&edges).unwrap(), HashMap::from([("city".into(), "supplier".into())]));
        let cycle = HashMap::from([
            ("a".into(), ("b".into(), LinkMode::Copied)),
            ("b".into(), ("a".into(), LinkMode::Copied)),
        ]);
        assert!(copied_roots(&cycle).is_err());
    }

    #[test]
    fn retaining_a_link_preserves_its_version_while_a_new_selection_uses_the_new_target() {
        let mut terms = OriginalTerms::default();
        terms.versions.insert("col_1_version".into(), ("col_1".into(), 5, 2));
        for (id, expected) in [(5, 2), (6, 9)] {
            let data = PhysicalRow::from_storage(HashMap::from([
                ("col_1".into(), Cell::Link { id, version: None }),
            ]));
            let mut writes = LinkWrites {
                versions: vec![("col_1_version".into(), Some(9))],
                projections: Vec::new(),
            };
            terms.apply(&data, &mut writes);
            assert_eq!(writes.versions[0].1, Some(expected));
        }
    }
}
