//! Move explicitly selected posting records together. Preview and confirmation
//! use the same serializable write path. Only a matching confirmation commits.
use std::collections::{BTreeMap, HashMap, HashSet};

use common::field_type::FieldType;
use common::proto::kompress::tables_data::{
    DuplicateMovement, DuplicateSourceRow, DuplicateValueChange, LedgerBalanceChange,
    LedgerCorrectionRequest, LedgerCorrectionResponse, LedgerMove, LedgerSourceChoice,
    LedgerSourcesRequest, LedgerSourcesResponse, PutTableDataRequest, RecordValueMode,
};
use prost::Message;
use sqlx::{PgPool, Postgres, Row, Transaction};
use tokio::sync::mpsc;
use tonic::{Code, Status};
use uuid::Uuid;

use super::{put_table_data, row_history};
use crate::auth::rbac::{self, action};
use crate::catalog::shared::cell::Cell;
use crate::catalog::shared::column_mapping::{TableColumnMapping, load_table_column_mappings};
use crate::catalog::shared::row_data::{ColumnNames, PhysicalRow, read_stored_row, stored_row_select};
use crate::catalog::shared::table_resolution::{require_data_scope, resolve_visible_table};
use crate::catalog::shared::table_source::{self, TableSource};
use crate::column_types::money::money_from_decimal;
use crate::column_types::stored_decimal::StoredDecimal;
use crate::error::internal;
use crate::search::{IndexCommand, IndexCommandData, notify_indexer};
use crate::table_definition::lifecycle_policy::load_table_lifecycle_policy;
use crate::table_definition::managed_table::ManagedTableKind;
use crate::table_definition::models::companion_role;
use crate::tables_data::grpc::UserTablePreferences;
use crate::tables_data::write_transaction;

const PAGE: usize = 50;
const MAX_MOVES: usize = 100;

fn stale() -> Status {
    crate::i18n::status(Code::FailedPrecondition, "server-correction-stale")
}

pub(super) fn unsupported() -> Status {
    crate::i18n::status(Code::FailedPrecondition, "server-correction-unsupported")
}

pub(super) struct Table {
    pub(super) id: i64,
    schema: i64,
    pub(super) name: String,
    pub(super) revision: i64,
    pub(super) source: TableSource,
    local_dynamic: bool,
    pub(super) columns: Vec<TableColumnMapping>,
    types: HashMap<String, FieldType>,
    required: HashSet<String>,
    select: String,
    ledgers: HashSet<String>,
    pub(super) hidden: HashSet<i64>,
}

pub(super) struct Snapshot {
    pub(super) revision: i64,
    pub(super) values: PhysicalRow<Cell>,
    pub(super) copies: HashMap<String, super::link_projections::StoredCopy>,
    manual: BTreeMap<String, bool>,
    underlying: HashMap<String, Cell>,
}

impl Snapshot {
    pub(super) async fn capture(
        tx: &mut Transaction<'_, Postgres>, table: i64, id: i64, revision: i64, values: PhysicalRow<Cell>,
    ) -> Result<Self, Status> {
        Ok(Self {
            revision, values,
            underlying: HashMap::new(),
            manual: super::value_overrides::manual_modes(tx, table, id).await?,
            copies: super::copied_fields::overrides(tx, table, id).await?,
        })
    }

    pub(super) fn balance(&self, name: &str) -> &Cell {
        self.underlying.get(name).unwrap_or_else(|| &self.values[name])
    }

    fn mode(&self, name: &str) -> RecordValueMode {
        value_mode(self.manual.get(name).copied(), self.copies.get(name))
    }
}

pub(super) fn value_mode(
    manual: Option<bool>, copy: Option<&super::link_projections::StoredCopy>,
) -> RecordValueMode {
    match (manual, copy) {
        (_, Some(value)) if value.manual.is_none() => RecordValueMode::Copied,
        (_, Some(_)) | (Some(true), _) => RecordValueMode::Manual,
        (Some(false), _) => RecordValueMode::Calculated,
        _ => RecordValueMode::Unspecified,
    }
}

/// A reset changes how the next edit behaves even if today's amount is identical.
pub(super) fn value_change(
    column: &TableColumnMapping, old: &Cell, new: &Cell, before: RecordValueMode, after: RecordValueMode,
) -> Option<DuplicateValueChange> {
    (old != new || before != after).then(|| DuplicateValueChange {
        column: column.display_name.clone(),
        field_type: row_history::public_type(&column.field_type).into(),
        before: Some(old.to_proto()), after: Some(new.to_proto()),
        mode_before: before.into(), mode_after: after.into(), retained_manual: None,
    })
}

impl Table {
    async fn load(
        tx: &mut Transaction<'_, Postgres>,
        role: &str,
        profile: &str,
        name: &str,
    ) -> Result<Self, Status> {
        let table = Self::for_review(tx, role, profile, name).await?;
        rbac::authorize_catalogue_on(tx, role, table.id, action::UPDATE).await?;
        Ok(table)
    }

    pub(super) async fn for_review(
        tx: &mut Transaction<'_, Postgres>,
        role: &str,
        profile: &str,
        name: &str,
    ) -> Result<Self, Status> {
        let table = Self::for_edit(tx, role, profile, name).await?;
        if !table.local_dynamic { return Err(unsupported()) }
        Ok(table)
    }

    /// A formula can also read a global or module record. Only corrections
    /// and copied-field reviews require a local dynamic table.
    pub(super) async fn for_edit(
        tx: &mut Transaction<'_, Postgres>,
        role: &str,
        profile: &str,
        name: &str,
    ) -> Result<Self, Status> {
        let table = resolve_visible_table(&mut **tx, profile, name).await?;
        let id = table.table_definition_id;
        rbac::authorize_catalogue_on(tx, role, id, action::READ).await?;
        let source = table_source::load(&mut **tx, id).await?;
        let (kind, revision, stored): (ManagedTableKind, i64, serde_json::Value) = sqlx::query_as(
            "SELECT table_kind, row_revision, columns FROM table_definitions
             WHERE id = $1 AND NOT deleted FOR SHARE",
        ).bind(id).fetch_one(&mut **tx).await.map_err(internal)?;
        let local_dynamic = !table.is_global && source.storage.is_none() && kind == ManagedTableKind::Dynamic;
        let columns = load_table_column_mappings(&mut **tx, id, &[]).await.map_err(internal)?;
        let hidden = sqlx::query_scalar("SELECT id FROM table_definition_columns WHERE table_definition_id = $1 AND hidden_from_forms")
            .bind(id).fetch_all(&mut **tx).await.map_err(internal)?.into_iter().collect();
        let names = ColumnNames::from_mappings(&columns)?;
        let visible = crate::capabilities::for_table_on(tx, id).await?
            .column_visibility(&table.table_name, &columns)?;
        let mut ledgers = HashSet::new();
        for column in crate::table_script::validation::read_columns(stored)? {
            if column.quantity_ledger {
                ledgers.insert(names.physical(&column.name)?.to_owned());
            }
        }
        let mut columns = columns;
        columns.retain(|column| !common::system_column::is_system_column(&column.physical_name));
        if columns.iter().any(|column| !visible.is_visible(&column.display_name)) {
            return Err(crate::i18n::status(Code::PermissionDenied, "server-correction-unsupported"));
        }
        let types: HashMap<_, _> = columns.iter()
            .map(|column| (column.physical_name.clone(), column.field_type.clone())).collect();
        let required = types.keys().cloned().chain(["row_revision".to_owned()]).collect();
        let select = stored_row_select(tx, id, &required, &types, &columns, "live.").await?;
        Ok(Self {
            id, name: table.table_name, schema: table.schema_id, revision, source,
            columns, types, required, select, ledgers, hidden, local_dynamic,
        })
    }

    pub(super) async fn read(&self, tx: &mut Transaction<'_, Postgres>, id: i64) -> Result<Snapshot, Status> {
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {} FROM {} live WHERE id = $1 AND NOT deleted", self.select, self.source.read_sql(),
        ))).bind(id).fetch_optional(&mut **tx).await.map_err(internal)?.ok_or_else(row_history::missing)?;
        let mut snapshot = Snapshot::capture(
            tx, self.id, id, row.try_get("row_revision").map_err(internal)?,
            read_stored_row(&row, &self.required, &self.types, &self.columns)?,
        ).await?;
        for name in &self.ledgers {
            if snapshot.manual.get(name) != Some(&true) { continue }
            let Cell::Money(value) = &snapshot.values[name] else { return Err(unsupported()) };
            let head = super::ledger_override::head(
                tx, self.schema, self.id, id, name, value.currency().iso_alpha_code,
            ).await?;
            snapshot.underlying.insert(name.clone(), Cell::Money(head.balance));
        }
        Ok(snapshot)
    }

    pub(super) async fn changes(
        &self, tx: &mut Transaction<'_, Postgres>, id: i64, before: &Snapshot, after: &Snapshot,
        target: bool, proof: &mut Vec<u8>,
    ) -> Result<DuplicateSourceRow, Status> {
        let mut row = DuplicateSourceRow { table_name: self.name.clone(), id, ..Default::default() };
        for column in &self.columns {
            let name = &column.physical_name;
            let (old, new) = (&before.values[name], &after.values[name]);
            if self.hidden.contains(&column.id) || target && self.ledgers.contains(name) {
                continue;
            }
            // The preview rolls back this link's destination. Bind the conversion itself.
            if column.generated_role.as_deref() == Some(companion_role::CONVERSION)
                && let Some(new_id) = new.link_id()
                && old.link_id() != Some(new_id)
            {
                let evidence = crate::modules::exchange_rates::application::review_evidence(
                    tx, &self.source.schema, new_id,
                ).await?;
                serde_json::to_writer(&mut *proof, &(self.id, id, column.id, old.link_id(), evidence)).map_err(internal)?;
                continue;
            }
            if old == new && before.underlying.contains_key(name) && after.underlying.contains_key(name) {
                if let Some(mut change) = value_change(
                    column, before.balance(name), after.balance(name), RecordValueMode::Calculated, RecordValueMode::Calculated,
                ) {
                    change.retained_manual = Some(new.to_proto());
                    row.changes.push(change);
                }
                continue;
            }
            row.changes.extend(value_change(column, old, new, before.mode(name), after.mode(name)));
        }
        Ok(row)
    }
}

// One active contribution per posting or script effect. Require an unambiguous
// real link to the card, never infer a transfer from an old journal entry.
async fn contributions(
    tx: &mut Transaction<'_, Postgres>,
    target: &Table,
    card: i64,
    table: &Table,
    id: i64,
    row: &Snapshot,
) -> Result<BTreeMap<String, Vec<DuplicateMovement>>, Status> {
    let amounts: Vec<(String, StoredDecimal, String, Vec<i64>)> = sqlx::query_as(
        "SELECT q.target_physical_column, q.signed_amount, q.unit,
                ARRAY(
                    SELECT p.link_column_id FROM table_definition_ledger_postings p
                    JOIN table_definition_columns c ON c.id = p.target_column_id
                    WHERE p.source_column_id = q.posting_column_id AND c.table_definition_id = $1
                      AND c.physical_name = q.target_physical_column
                    UNION
                    SELECT d.link_column_id FROM script_dependencies d
                    WHERE d.script_id = q.script_id AND d.target_table_id = $1
                      AND d.dependency_type = 'quantity_effect' AND d.link_column_id IS NOT NULL
                )
         FROM quantity_ledger_contributions q
         WHERE q.target_table_definition_id = $1 AND q.target_row_id = $2
           AND q.source_table_definition_id = $3 AND q.source_row_id = $4
         ORDER BY q.posting_column_id, q.script_id, q.effect_index",
    ).bind(target.id).bind(card).bind(table.id).bind(id)
        .fetch_all(&mut **tx).await.map_err(internal)?;
    let mut groups = BTreeMap::<String, Vec<DuplicateMovement>>::new();
    for (physical, amount, unit, links) in amounts {
        let mut candidates = table.columns.iter().filter(|column| {
            links.contains(&column.id) && row.values[&column.physical_name].link_id() == Some(card)
        });
        let Some(link) = candidates.next() else { continue };
        if candidates.next().is_some() { continue }
        let column = target.columns.iter().find(|c| c.physical_name == physical).ok_or_else(unsupported)?;
        let value = if column.field_type.is_money() {
            Cell::Money(money_from_decimal(amount.0, &unit).map_err(internal)?)
        } else {
            Cell::Decimal(amount.0)
        };
        groups.entry(link.display_name.clone()).or_default().push(DuplicateMovement {
            table_name: target.name.clone(), column: column.display_name.clone(),
            target_id: Some(card), value: Some(value.to_proto()), effective_on: None,
        });
    }
    Ok(groups)
}

pub(crate) async fn list(
    pool: &PgPool,
    role: &str,
    request: LedgerSourcesRequest,
) -> Result<LedgerSourcesResponse, Status> {
    let mut tx = pool.begin().await.map_err(internal)?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .execute(&mut *tx).await.map_err(internal)?;
    require_data_scope(&mut *tx, &request.profile_name).await?;
    let target = Table::load(&mut tx, role, &request.profile_name, &request.table_name).await?;
    target.read(&mut tx, request.id).await?;
    let sources: Vec<(i64, String)> = sqlx::query_as(
        "SELECT DISTINCT t.id, t.table_name FROM quantity_ledger_contributions q
         JOIN table_definitions t ON t.id = q.source_table_definition_id
         WHERE q.target_table_definition_id = $1 AND q.target_row_id = $2
           AND t.schema_id = $3 AND NOT t.deleted AND t.table_kind = 'dynamic'",
    ).bind(target.id).bind(request.id).bind(target.schema)
        .fetch_all(&mut *tx).await.map_err(internal)?;
    let mut tables = BTreeMap::new();
    for (id, name) in sources {
        match Table::load(&mut tx, role, &request.profile_name, &name).await {
            Ok(table) if table.id == id => { tables.insert(id, table); }
            Ok(_) => return Err(stale()),
            Err(error) if error.code() == Code::PermissionDenied => continue,
            Err(error) => return Err(error),
        }
    }
    let ids = tables.keys().copied().collect::<Vec<_>>();
    let mut rows: Vec<(i64, i64)> = sqlx::query_as(
        "SELECT DISTINCT source_table_definition_id, source_row_id FROM quantity_ledger_contributions
         WHERE target_table_definition_id = $1 AND target_row_id = $2
           AND source_table_definition_id = ANY($3)
         ORDER BY source_table_definition_id, source_row_id DESC LIMIT $4 OFFSET $5",
    ).bind(target.id).bind(request.id).bind(&ids).bind((PAGE + 1) as i64)
        .bind(i64::from(request.offset)).fetch_all(&mut *tx).await.map_err(internal)?;
    let mut result = LedgerSourcesResponse { more: rows.len() > PAGE, ..Default::default() };
    rows.truncate(PAGE);
    for (table_id, id) in rows {
        let table = &tables[&table_id];
        let row = table.read(&mut tx, id).await?;
        for (link_column, movements) in contributions(&mut tx, &target, request.id, table, id, &row).await? {
            result.rows.push(LedgerSourceChoice {
                source: Some(LedgerMove {
                    table_name: table.name.clone(), id, link_column, expected_revision: row.revision,
                }),
                movements,
            });
        }
    }
    Ok(result)
}

pub(super) fn negative(value: &Cell) -> bool {
    match value {
        Cell::Integer(value) => *value < 0,
        Cell::Decimal(value) => *value < rust_decimal::Decimal::ZERO,
        Cell::Money(value) => *value.amount() < rust_decimal::Decimal::ZERO,
        _ => false,
    }
}

pub(crate) async fn correct(
    pool: &PgPool,
    indexer: &mpsc::Sender<IndexCommand>,
    role: &str,
    actor: Uuid,
    preferences: &UserTablePreferences,
    request: LedgerCorrectionRequest,
    apply: bool,
) -> Result<LedgerCorrectionResponse, Status> {
    write_transaction::retry(|| {
        correct_attempt(pool, indexer, role, actor, preferences, request.clone(), apply)
    }).await
}

async fn correct_attempt(
    pool: &PgPool,
    indexer: &mpsc::Sender<IndexCommand>,
    role: &str,
    actor: Uuid,
    preferences: &UserTablePreferences,
    mut request: LedgerCorrectionRequest,
    apply: bool,
) -> Result<LedgerCorrectionResponse, Status> {
    let confirmation = std::mem::take(&mut request.preview_token);
    if request.id <= 0 || request.destination_id <= 0 || request.id == request.destination_id
        || request.selections.is_empty() || request.selections.len() > MAX_MOVES
        || apply == confirmation.is_empty()
    {
        return Err(stale());
    }
    let mut tx = write_transaction::begin(pool).await?;
    require_data_scope(&mut *tx, &request.profile_name).await?;
    let target = Table::load(&mut tx, role, &request.profile_name, &request.table_name).await?;
    let policy = load_table_lifecycle_policy(&mut *tx, target.id).await?;
    let ids = [request.id, request.destination_id];
    let locked: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT id FROM {} WHERE id = ANY($1) AND NOT deleted ORDER BY id FOR UPDATE",
        target.source.physical_relation(),
    ))).bind(&ids[..]).fetch_all(&mut *tx).await.map_err(internal)?;
    if locked.len() != 2 || target.ledgers.is_empty() {
        return Err(stale());
    }
    let original = target.read(&mut tx, ids[0]).await?;
    let destination = target.read(&mut tx, ids[1]).await?;
    let mut proof = actor.as_bytes().to_vec();
    request.encode_length_delimited(&mut proof).map_err(internal)?;
    for item in [target.id, target.revision, original.revision, destination.revision] {
        proof.extend_from_slice(&item.to_be_bytes());
    }

    // Validate the entire selection before moving the first row. Never accept
    // a caller-supplied amount, arbitrary link, or implicit sibling selection.
    let mut tables = BTreeMap::new();
    let mut planned = BTreeMap::new();
    for selection in &request.selections {
        if selection.id <= 0 || selection.expected_revision <= 0 { return Err(stale()) }
        if !tables.contains_key(&selection.table_name) {
            let table = Table::load(&mut tx, role, &request.profile_name, &selection.table_name).await?;
            if table.schema != target.schema || table.name != selection.table_name {
                return Err(stale());
            }
            tables.insert(table.name.clone(), table);
        }
        let table = &tables[&selection.table_name];
        let before = table.read(&mut tx, selection.id).await?;
        if selection.expected_revision != before.revision { return Err(stale()) }
        let mut active = contributions(&mut tx, &target, ids[0], table, selection.id, &before).await?;
        let movements = active.remove(&selection.link_column).ok_or_else(stale)?;
        proof.extend_from_slice(&table.id.to_be_bytes());
        proof.extend_from_slice(&table.revision.to_be_bytes());
        for movement in movements {
            movement.encode_length_delimited(&mut proof).map_err(internal)?;
        }
        if planned.insert((table.id, selection.id), (selection, before)).is_some() {
            return Err(unsupported());
        }
    }

    let mut result = LedgerCorrectionResponse::default();
    for (selection, _) in planned.values() {
        // Preserving an owner can advance another selected child's revision.
        // Every original revision was checked above in this serializable
        // snapshot. An outside write still causes a serialization failure.
        let table = &tables[&selection.table_name];
        let current = table.read(&mut tx, selection.id).await?;
        let link = Cell::Link { id: ids[1], version: None };
        let names = ColumnNames::from_mappings(&table.columns)?;
        let physical_link = names.physical(&selection.link_column)?;
        let update = PutTableDataRequest {
            profile_name: request.profile_name.clone(),
            table_name: selection.table_name.clone(),
            id: selection.id,
            expected_revision: current.revision,
            data: HashMap::from([(selection.link_column.clone(), if current.manual.contains_key(physical_link) {
                common::proto::kompress::common::CellWrite::manual(link.to_proto())
            } else {
                link.to_proto().into()
            })]),
        };
        Box::pin(put_table_data::put_table_data_attempt_with_transaction(
            pool, update, indexer, &preferences.timezone, Some(&preferences.phone_country),
            false, &[], None, Some(actor), Some(&mut tx),
            put_table_data::UpdatePurpose::CorrectLedgers([(target.id, ids[0]), (target.id, ids[1])]), None, None,
        )).await?;
    }

    // Read the final state after all scripts, copied terms and ledger postings
    // have settled. Intermediate balances are never used to reject the batch.
    super::live_results::settle(&mut tx, Some(actor)).await?;
    for (selection, before) in planned.values() {
        let table = &tables[&selection.table_name];
        let after = table.read(&mut tx, selection.id).await?;
        let mut row = table.changes(&mut tx, selection.id, before, &after, false, &mut proof).await?;
        row.underlying_copies = super::copied_fields::underlying_changes(&table.columns, &before.copies, &after.copies);
        row.movements = contributions(&mut tx, &target, ids[1], table, selection.id, &after).await?
            .remove(&selection.link_column).ok_or_else(unsupported)?;
        result.rows.push(row);
    }
    for (id, before) in [(ids[0], original), (ids[1], destination)] {
        let after = target.read(&mut tx, id).await?;
        for column in &target.columns {
            let name = &column.physical_name;
            if !target.ledgers.contains(name) { continue }
            let value = after.balance(name);
            result.balances.push(LedgerBalanceChange {
                id, column: column.display_name.clone(),
                before: Some(before.balance(name).to_proto()), after: Some(value.to_proto()),
                blocked: policy.nonnegative_ledger_columns.contains(name) && negative(value),
            });
        }
        let changed = target.changes(&mut tx, id, &before, &after, true, &mut proof).await?;
        if !changed.changes.is_empty() { result.rows.push(changed) }
    }
    result.encode_length_delimited(&mut proof).map_err(internal)?;
    let digest = crate::digest::sha256_hex(&proof);
    let blocked = result.balances.iter().any(|balance| balance.blocked);
    if !blocked {
        crate::ledgers::numeric::require_final_balances(&mut tx).await?;
    }
    if !apply {
        tx.rollback().await.map_err(internal)?;
        if !blocked { result.preview_token = digest }
        return Ok(result);
    }
    if blocked || digest != confirmation { return Err(stale()) }
    write_transaction::commit(tx, Some(actor)).await?;
    for selection in request.selections {
        notify_indexer(indexer, IndexCommand::AddOrUpdate(IndexCommandData {
            profile_name: request.profile_name.clone(), table_name: selection.table_name, row_id: selection.id,
        }));
    }
    for id in ids {
        notify_indexer(indexer, IndexCommand::AddOrUpdate(IndexCommandData {
            profile_name: request.profile_name.clone(), table_name: target.name.clone(), row_id: id,
        }));
    }
    Ok(result)
}
