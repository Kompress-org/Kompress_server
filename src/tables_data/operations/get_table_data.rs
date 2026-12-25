use crate::catalog::shared::schema_qualifier::quote_identifier;
use crate::catalog::shared::link_paths::{current_snapshot, suspension_sql};
use crate::db::DatabaseContext;
// src/tables_data/operations/get_table_data.rs

use crate::catalog::module_tables::table_spec::HistoryPolicy;
use crate::catalog::shared::column_mapping::TableColumnMapping;
use crate::catalog::shared::column_mapping::{load_table_column_mappings, ordered_display_names};
use crate::catalog::shared::table_resolution::ResolvedTable;
use crate::column_types::column_text::{column_text, reads_natively};
use crate::column_types::temporal::InstantText;
use common::proto::kompress::table_definition::{ColumnDefinition, LinkMode};
use common::proto::kompress::tables_data::{
    GetTableDataRequest, GetTableDataResponse, GetTableDataVersionRequest, ResolvedTableLink,
    ResolvedTableLinkStatus, ResolvedTableLinkUpdate, ResolvedTableLinkVersion,
};
use common::system_column::LEADING_SYSTEM_COLUMNS;
use sqlx::{Row, ValueRef};
use std::collections::{BTreeSet, HashMap, HashSet};
use tonic::Status;

use crate::capabilities::ValueBindings;

pub(crate) use crate::catalog::shared::link_paths::{Labelled, LinkLabels, display_value};

pub async fn get_table_data(
    db_pool: &DatabaseContext,
    request: GetTableDataRequest,
) -> Result<GetTableDataResponse, Status> {
    get_table_data_for_timezone(db_pool, request, "UTC").await
}

pub async fn get_table_data_for_timezone(
    db_pool: &DatabaseContext,
    request: GetTableDataRequest,
    user_timezone: &str,
) -> Result<GetTableDataResponse, Status> {
    get_table_data_for_timezone_with_link_access(db_pool, request, user_timezone, None).await
}

pub async fn get_table_data_for_timezone_with_link_access(
    db_pool: &DatabaseContext,
    request: GetTableDataRequest,
    user_timezone: &str,
    readable_link_targets: Option<&HashSet<i64>>,
) -> Result<GetTableDataResponse, Status> {
    load_table_data_version_for_timezone(
        db_pool,
        request.profile_name,
        request.table_name,
        request.id,
        0,
        user_timezone,
        readable_link_targets,
    )
    .await
}

pub async fn get_table_data_version_for_timezone(
    db_pool: &DatabaseContext,
    request: GetTableDataVersionRequest,
    user_timezone: &str,
) -> Result<GetTableDataResponse, Status> {
    get_table_data_version_for_timezone_with_link_access(db_pool, request, user_timezone, None)
        .await
}

pub async fn get_table_data_version_for_timezone_with_link_access(
    db_pool: &DatabaseContext,
    request: GetTableDataVersionRequest,
    user_timezone: &str,
    readable_link_targets: Option<&HashSet<i64>>,
) -> Result<GetTableDataResponse, Status> {
    load_table_data_version_for_timezone(
        db_pool,
        request.profile_name,
        request.table_name,
        request.id,
        request.version,
        user_timezone,
        readable_link_targets,
    )
    .await
}

async fn load_table_data_version_for_timezone(
    db_pool: &DatabaseContext,
    profile_name: String,
    table_name: String,
    record_id: i64,
    requested_version: i64,
    user_timezone: &str,
    readable_link_targets: Option<&HashSet<i64>>,
) -> Result<GetTableDataResponse, Status> {
    let read_plans = crate::catalog::shared::read_plan_cache::read(db_pool).await;
    crate::catalog::shared::table_resolution::require_data_scope(db_pool, &profile_name).await?;
    let resolved = crate::catalog::shared::table_resolution::resolve_visible_table(
        db_pool,
        &profile_name,
        &table_name,
    )
    .await?;
    let mut response = load_table_data_version_with_resolved(
        db_pool,
        &read_plans,
        profile_name,
        resolved.clone(),
        record_id,
        requested_version,
        user_timezone,
        readable_link_targets,
    )
    .await?;
    response.owned_children = super::owned_history::read(
        db_pool, &resolved, record_id, requested_version,
        super::owned_history::ReadAccess::Tables(readable_link_targets),
    ).await?;
    Ok(response)
}

pub(crate) async fn load_table_data_version_with_resolved(
    db_pool: &DatabaseContext,
    read_plans: &crate::catalog::shared::read_plan_cache::ReadPlans,
    profile_name: String,
    resolved: ResolvedTable,
    record_id: i64,
    requested_version: i64,
    user_timezone: &str,
    readable_link_targets: Option<&HashSet<i64>>,
) -> Result<GetTableDataResponse, Status> {
    let source_plan = read_plans
        .load(resolved.table_definition_id, || {
            load_table_read_plan(db_pool, resolved)
        })
        .await?;
    let source_table_id = source_plan.resolved.table_definition_id;
    let mut loaded = load_table_data_payload_with_plan(
        db_pool,
        read_plans,
        readable_link_targets,
        &profile_name,
        &source_plan,
        record_id,
        requested_version,
        user_timezone,
    )
    .await?;
    let labels = LinkLabels {
        db_pool,
        read_plans,
        profile_name: &profile_name,
        instants: InstantText::UserZone(user_timezone),
    };
    let versions = loaded.links.iter().map(|link| (link.display_name.clone(), link.read.clone())).collect();
    let names = labels.links(&source_plan, &[&loaded.response.data], &[versions], Labelled::Display, crate::catalog::shared::link_paths::MAX_DEPTH, requested_version != 0).await?;
    loaded.response.row_display_values = crate::catalog::shared::link_paths::display_values(&loaded.response, &names[0]);
    source_plan
        .value_bindings
        .decorate_read_response(
            db_pool,
            &profile_name,
            source_table_id,
            record_id,
            &mut loaded.response,
        )
        .await?;

    let mut pending_by_target = HashMap::<i64, (ResolvedTable, Vec<(StoredLink, i64)>)>::new();
    for link in loaded.links {
        let id = link.id;
        pending_by_target
            .entry(link.target.table_definition_id)
            .or_insert_with(|| (link.target.clone(), Vec::new()))
            .1
            .push((link, id));
    }

    if pending_by_target.len() == 1 {
        let (target_table_id, (target, pending_links)) = pending_by_target.into_iter().next().unwrap();
        let target_plan = if target_table_id == source_table_id {
            source_plan.clone()
        } else {
            read_plans
                .load(target.table_definition_id, || {
                    load_table_read_plan(db_pool, target)
                })
                .await?
        };
        let requested_rows = pending_links
            .iter()
            .map(|(link, id)| (*id, if link.mode == LinkMode::Lookup { 0 } else { link.read.version }))
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        let target_readable =
            readable_link_targets.is_none_or(|targets| targets.contains(&target_table_id));
        let mut batched_rows = load_link_rows_batch(
            db_pool,
            &profile_name,
            &target_plan,
            &requested_rows,
            InstantText::UserZone(user_timezone),
            target_readable,
        )
        .await?;
        labels.name_batched(&target_plan, &mut batched_rows).await?;
        apply_resolved_links(
            &mut loaded.response.resolved_links,
            &target_plan,
            pending_links,
            &batched_rows,
            target_readable,
            user_timezone,
        )?;
    } else if !pending_by_target.is_empty() {
        let labels_ref = &labels;
        let source_plan_ref = &source_plan;
        let profile_ref = profile_name.as_str();
        let futures = pending_by_target
            .into_iter()
            .map(|(target_table_id, (target, pending_links))| async move {
                let target_plan = if target_table_id == source_table_id {
                    source_plan_ref.clone()
                } else {
                    read_plans
                        .load(target.table_definition_id, || {
                            load_table_read_plan(db_pool, target)
                        })
                        .await?
                };
                let requested_rows = pending_links
                    .iter()
                    .map(|(link, id)| {
                        (*id, if link.mode == LinkMode::Lookup { 0 } else { link.read.version })
                    })
                    .collect::<BTreeSet<_>>()
                    .into_iter()
                    .collect::<Vec<_>>();
                let target_readable =
                    readable_link_targets.is_none_or(|targets| targets.contains(&target_table_id));
                let mut batched_rows = load_link_rows_batch(
                    db_pool,
                    profile_ref,
                    &target_plan,
                    &requested_rows,
                    InstantText::UserZone(user_timezone),
                    target_readable,
                )
                .await?;
                labels_ref.name_batched(&target_plan, &mut batched_rows).await?;
                Ok::<_, Status>((target_plan, pending_links, batched_rows, target_readable))
            });
        for (target_plan, pending_links, batched_rows, target_readable) in
            futures::future::try_join_all(futures).await?
        {
            apply_resolved_links(
                &mut loaded.response.resolved_links,
                &target_plan,
                pending_links,
                &batched_rows,
                target_readable,
                user_timezone,
            )?;
        }
    }

    Ok(loaded.response)
}

fn apply_resolved_links(
    resolved_links: &mut HashMap<String, ResolvedTableLink>,
    target_plan: &TableReadPlan,
    pending_links: Vec<(StoredLink, i64)>,
    batched_rows: &HashMap<(i64, i64), BatchedLinkRow>,
    target_readable: bool,
    user_timezone: &str,
) -> Result<(), Status> {
    for (link, id) in pending_links {
        let key_version = if link.mode == LinkMode::Lookup { 0 } else { link.read.version };
        let Some(saved) = batched_rows.get(&(id, key_version)) else {
            resolved_links.insert(link.display_name, unavailable_link(id));
            continue;
        };
        // Batched rows are keyed by generation. Apply captured values to
        // this edge only, since another edge can use the same generation
        // at a different movement. Never reintroduce a filtered field.
        let mut resolved = saved.saved.clone();
        for column in &target_plan.column_mappings {
            let Some(output) = resolved.data.get_mut(&column.display_name) else { continue };
            let Some(captured) = link.read.cells.get(&column.physical_name) else {
                if link.read.versioned.as_ref().is_some_and(|names| !names.contains(&column.physical_name)) {
                    output.clear();
                }
                continue;
            };
            let cell = captured.read(column)?;
            // GetTableData exposes formatted columns. Resolve aliases for
            // actual text only, and use the currency from the same pin.
            *output = match cell {
                crate::catalog::shared::cell::Cell::Text(text) => target_plan.option_aliases
                    .get(&column.display_name).and_then(|aliases| aliases.get(&text)).cloned().unwrap_or(text),
                crate::catalog::shared::cell::Cell::Temporal(text)
                    if matches!(column.field_type, common::field_type::FieldType::Instant(_)) =>
                    crate::column_types::temporal::format_timestamp_for_user(
                        text.parse().map_err(crate::error::data_loss)?, user_timezone,
                    )?,
                other => other.to_string(),
            };
            if let Some(field) = column.row_currency.source_currency_field()
                && let Some(output) = resolved.data.get_mut(field)
            {
                *output = captured.currency().unwrap_or_default().to_owned();
            }
        }
        if let Some(label) = link.read.label {
            resolved.row_display_values = label;
        }
        let value = if target_readable {
            saved.resolved_link(id, resolved)?
        } else {
            ResolvedTableLink {
                id,
                saved: Some(restricted_link_version(resolved.row_version, resolved)),
                status: ResolvedTableLinkStatus::Restricted as i32,
                newer: None,
            }
        };
        resolved_links.insert(link.display_name, value);
    }
    Ok(())
}

#[derive(Clone, Debug)]
struct StoredLink {
    display_name: String,
    target: ResolvedTable,
    id: i64,
    read: LinkRead,
    mode: LinkMode,
}

#[derive(Clone, Debug)]
pub(crate) struct LinkRead {
    pub(crate) version: i64,
    pub(crate) label: Option<Vec<String>>,
    pub(crate) held: bool,
    cells: std::collections::BTreeMap<String, super::link_positions::CapturedCell>,
    versioned: Option<BTreeSet<String>>,
}

#[derive(Clone)]
pub(crate) struct LinkColumnPlan {
    pub(crate) display_name: String,
    pub(crate) target: ResolvedTable,
    pub(crate) version_column: String,
    pub(crate) mode: LinkMode,
    pub(crate) alias: String,
}

#[derive(Clone)]
pub(crate) struct TableReadPlan {
    pub(crate) resolved: ResolvedTable,
    pub(crate) qualified_table: String,
    pub(crate) base_read_sql: String,
    pub(crate) retirement_relation: Option<String>,
    snapshot_source: String,
    at_version: String,
    current_snapshot_source: String,
    conversion_proof: bool,
    history: HistoryPolicy,
    text_storage_columns: HashSet<String>,
    pub(crate) column_mappings: Vec<TableColumnMapping>,
    all_column_names: Vec<String>,
    ledger_columns: std::sync::Arc<HashSet<String>>,
    pub(crate) row_display_columns: Vec<String>,
    pub(crate) public_projection_display_columns: Option<Vec<String>>,
    pub(crate) link_columns: Vec<LinkColumnPlan>,
    link_target_objects: Vec<(i64, String)>,
    pub(crate) internal_columns: HashSet<String>,
    pub(crate) virtual_columns: HashSet<String>,
    pub(crate) value_bindings: ValueBindings,
    pub(crate) column_visibility: crate::capabilities::ColumnVisibility,
    pub(crate) option_aliases: crate::catalog::shared::option_aliases::OutputAliases,
    pub(crate) currency_sources: crate::column_types::row_currency::CurrencySources,
}

impl TableReadPlan {
    pub(crate) fn readable_link_targets(&self, role: &str) -> Result<HashSet<i64>, Status> {
        let mut readable = HashSet::with_capacity(self.link_target_objects.len());
        for (target_id, object) in &self.link_target_objects {
            if crate::auth::rbac::enforce(role, object, crate::auth::rbac::action::READ)
                .map_err(|error| crate::error::internal(error.to_string()))?
            {
                readable.insert(*target_id);
            }
        }
        Ok(readable)
    }
}

struct LoadedRowPayload {
    response: GetTableDataResponse,
    links: Vec<StoredLink>,
}

pub(crate) async fn load_table_read_plan(
    db_pool: &DatabaseContext,
    resolved: ResolvedTable,
) -> Result<TableReadPlan, Status> {
    let definition =
        sqlx::query!(r#"SELECT columns, row_display_columns FROM table_definitions WHERE id = $1 AND deleted = FALSE"#, resolved.table_definition_id)
            .fetch_optional(db_pool)
            .await
            .map_err(|error| crate::error::internal(format!("Table lookup error: {error}")))?
            .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-b654319287ec"))?;
    let stored_columns_json = definition.columns;
    let row_display_columns = definition.row_display_columns;
    let stored_columns: Vec<ColumnDefinition> = serde_json::from_value(stored_columns_json)
        .map_err(|error| crate::error::internal(format!("Column parsing error: {error}")))?;
    let mut ledger_columns = HashSet::new();
    for column in stored_columns.iter().filter(|column| column.child_reference.is_none()) {
        let declaration = crate::table_definition::models::ColumnDeclaration::from_request(column.clone())?;
        if crate::table_definition::models::is_ledger_backed(&declaration) {
            ledger_columns.insert(declaration.name);
        }
    }
    let column_mappings =
        load_table_column_mappings(db_pool, resolved.table_definition_id, &stored_columns)
            .await
            .map_err(|error| {
                crate::error::internal(format!("Column mapping lookup error: {error}"))
            })?;
    let mut all_column_names = LEADING_SYSTEM_COLUMNS
        .iter()
        .map(|column| column.name.to_string())
        .collect::<Vec<_>>();
    let currency_sources = {
        let mut connection = db_pool.acquire().await.map_err(crate::error::internal)?;
        crate::column_types::row_currency::CurrencySources::load(&mut connection, resolved.table_definition_id, &column_mappings).await?
    };
    all_column_names.extend(ordered_display_names(&column_mappings));

    let link_rows = sqlx::query(
        "SELECT source_column.display_name, link.version_column_name, link.mode,
                target.id AS target_table_id, target.table_name AS target_table_name,
                target.is_global AS target_is_global,
                target_schema.id AS target_schema_id,
                target_schema.name AS target_schema_name,
                COALESCE(target_root.table_name, target.table_name) AS target_root_name
         FROM table_definition_links link
         JOIN table_definition_columns source_column ON source_column.id = link.column_id
         JOIN table_definitions target ON target.id = link.linked_table_id AND target.deleted = FALSE
         JOIN schemas target_schema ON target_schema.id = target.schema_id
         LEFT JOIN table_definitions target_root ON target_root.id = target.root_table_definition_id
         WHERE link.source_table_id = $1
         ORDER BY source_column.ordinal",
    )
    .bind(resolved.table_definition_id)
    .fetch_all(db_pool)
    .await
    .map_err(|error| crate::error::internal(format!("Link version lookup error: {error}")))?;
    let mut link_columns = Vec::with_capacity(link_rows.len());
    let mut link_target_objects = Vec::new();
    let mut seen_link_targets = HashSet::new();
    for (index, row) in link_rows.into_iter().enumerate() {
        let mode: i16 = row.try_get("mode").map_err(plan_row_error)?;
        let display_name: String = row.try_get("display_name").map_err(plan_row_error)?;
        let version_column: String = row.try_get("version_column_name").map_err(plan_row_error)?;
        let target_table_id: i64 = row.try_get("target_table_id").map_err(plan_row_error)?;
        let target_table_name: String = row.try_get("target_table_name").map_err(plan_row_error)?;
        let target_is_global: bool = row.try_get("target_is_global").map_err(plan_row_error)?;
        let target_schema_id: i64 = row.try_get("target_schema_id").map_err(plan_row_error)?;
        let target_schema_name: String = row.try_get("target_schema_name").map_err(plan_row_error)?;
        let target_root_name: String = row.try_get("target_root_name").map_err(plan_row_error)?;
        if seen_link_targets.insert(target_table_id) {
            link_target_objects.push((
                target_table_id,
                crate::auth::rbac::table_object(&target_schema_name, &target_root_name),
            ));
        }
        link_columns.push(LinkColumnPlan {
            mode: crate::table_definition::models::parse_link_mode(mode)?,
            display_name,
            target: ResolvedTable {
                schema_id: target_schema_id,
                schema_name: target_schema_name,
                table_definition_id: target_table_id,
                table_name: target_table_name,
                is_global: target_is_global,
            },
            version_column,
            alias: format!("__link_version_{index}"),
        });
    }
    let source =
        crate::catalog::shared::table_source::load(db_pool, resolved.table_definition_id).await?;
    let qualified_table = source.read_sql();
    let base_read_sql = match &source.storage {
        Some(storage) => storage.read_sql(source.schema_id),
        None => source.physical_relation(),
    };
    let virtual_columns = source
        .link_paths
        .as_ref()
        .map(|paths| paths.virtual_columns.clone())
        .unwrap_or_default();
    let mut internal_columns: HashSet<String> = common::system_column::internal_column_names()
        .map(str::to_string)
        .collect();
    internal_columns.extend(link_columns.iter().map(|link| link.version_column.clone()));
    let selected_modules =
        crate::capabilities::for_table(db_pool, resolved.table_definition_id).await?;
    // The binding is table metadata, not row data. Resolving it with the rest of
    // the plan avoids adding a binding metadata query per row.
    let value_bindings = {
        let mut connection = db_pool.acquire().await.map_err(crate::error::internal)?;
        selected_modules
            .value_bindings_for_selected(&mut connection, resolved.table_definition_id)
            .await?
    };
    let option_aliases = crate::catalog::shared::option_aliases::load_output_aliases(
        db_pool,
        resolved.table_definition_id,
    )
    .await?;

    let column_visibility =
        selected_modules.column_visibility(&resolved.table_name, &column_mappings)?;
    let public_projection_display_columns =
        selected_modules.public_row_display_columns(&resolved.table_name)?;
    let at_version = crate::catalog::shared::link_paths::join_at_version(
        &source, resolved.table_definition_id, "current_row", "requested.saved_version", "saved_row",
    );
    let current_snapshot_source = source.snapshot_sql(&current_snapshot(
        &source, resolved.table_definition_id, "current_source",
    ));
    let retirement_relation = if source.has_retirement_columns() {
        let mut conn = db_pool.acquire().await.map_err(crate::error::internal)?;
        Some(crate::tables_data::RetirementView::load(&mut conn, resolved.table_definition_id, &source).await?.relation)
    } else {
        None
    };
    Ok(TableReadPlan {
        resolved,
        qualified_table,
        base_read_sql,
        retirement_relation,
        snapshot_source: source.snapshot_sql("saved_snapshot.snapshot"),
        current_snapshot_source,
        at_version,
        conversion_proof: source.storage.as_ref().is_some_and(|storage| storage.relation == "conversions"),
        history: source.history(),
        text_storage_columns: source
            .storage
            .as_ref()
            .into_iter()
            .flat_map(|storage| &storage.columns)
            .filter(|column| column.column_type.text_representation())
            .map(|column| column.physical_name.clone())
            .collect(),
        column_mappings,
        all_column_names,
        ledger_columns: std::sync::Arc::new(ledger_columns),
        row_display_columns,
        public_projection_display_columns,
        link_columns,
        link_target_objects,
        internal_columns,
        virtual_columns,
        value_bindings,
        column_visibility,
        option_aliases,
        currency_sources,
    })
}

fn plan_row_error(error: sqlx::Error) -> Status {
    crate::error::internal(format!("Invalid table read metadata: {error}"))
}

/// Rows of one table at the given `(id, version)`, current or saved, read
/// like any other row. A row missing at that version, or deleted in its
/// current version, is left out. Instants keep their canonical spelling.
pub(crate) struct BatchedLinkRow {
    pub(crate) saved: GetTableDataResponse,
    pub(crate) current: Option<GetTableDataResponse>,
    current_version: i64,
    ledger_columns: std::sync::Arc<HashSet<String>>,
    pub(crate) current_revision: i64,
    pub(crate) current_deleted: bool,
    pub(crate) current_retired: bool,
    pub(crate) saved_link_versions: HashMap<String, LinkRead>,
    pub(crate) current_link_versions: HashMap<String, LinkRead>,
}

impl BatchedLinkRow {
    /// Compare the visible values saved on this edge with the current row.
    pub(crate) fn resolved_link(&self, id: i64, resolved: GetTableDataResponse) -> Result<ResolvedTableLink, Status> {
        let changed_fields = self.current.as_ref()
            .map(|current| changed_link_fields(&resolved.data, &current.data)).unwrap_or_default();
        let (status, newer) = if self.current_deleted {
            (ResolvedTableLinkStatus::Deleted, None)
        } else if self.current_version == resolved.row_version
            // Balance movements have their own review and do not supersede a link.
            && changed_fields.iter().all(|name| self.ledger_columns.contains(name))
        {
            (ResolvedTableLinkStatus::Current, None)
        } else {
            let current = self.current.as_ref().ok_or_else(|| {
                crate::error::internal("Current linked row data was not loaded")
            })?;
            (
                ResolvedTableLinkStatus::Superseded,
                Some(ResolvedTableLinkUpdate {
                    version: self.current_version,
                    data: current.data.clone(),
                    row_display_values: current.row_display_values.clone(),
                    changed_fields,
                }),
            )
        };
        Ok(ResolvedTableLink {
            id,
            saved: Some(ResolvedTableLinkVersion {
                version: resolved.row_version,
                data: resolved.data,
                row_display_values: resolved.row_display_values,
                row_display_columns: resolved.row_display_columns,
            }),
            status: status as i32,
            newer,
        })
    }
}

fn selected_link_columns(plan: &TableReadPlan, include_full_data: bool) -> Vec<String> {
    if include_full_data {
        plan.all_column_names.clone()
    } else {
        plan.row_display_columns.clone()
    }
}

pub(crate) async fn load_link_rows_batch(
    db_pool: &DatabaseContext,
    profile_name: &str,
    plan: &TableReadPlan,
    requested_rows: &[(i64, i64)],
    instants: InstantText<'_>,
    include_full_data: bool,
) -> Result<HashMap<(i64, i64), BatchedLinkRow>, Status> {
    if requested_rows.is_empty() {
        return Ok(HashMap::new());
    }
    let ids = requested_rows.iter().map(|(id, _)| *id).collect::<Vec<_>>();
    let versions = requested_rows
        .iter()
        .map(|(_, version)| *version)
        .collect::<Vec<_>>();
    let all_live = requested_rows.iter().all(|(_, version)| *version == 0);
    let need_current = include_full_data && !all_live;
    let need_saved_version = !all_live && plan.history != HistoryPolicy::CurrentOnly;
    let has_links = !plan.link_columns.is_empty();
    let mut selected_columns = vec![
        "requested.id AS __requested_id".to_string(),
        "requested.saved_version AS __saved_version".to_string(),
        "current_row.version AS __current_version".to_string(),
        "current_row.row_revision AS __current_revision".to_string(),
        "current_row.deleted AS __current_deleted".to_string(),
        if plan.retirement_relation.is_some() {
            "__retirement.retired_at IS NOT NULL AS __current_retired".to_string()
        } else {
            "FALSE AS __current_retired".to_string()
        },
    ];
    for link in &plan.link_columns {
        let column = quote_identifier(&link.version_column);
        let expression = if !need_saved_version {
            format!("current_row.{column}")
        } else {
            format!("CASE WHEN requested.saved_version = 0 THEN current_row.{column} ELSE saved_row.{column} END")
        };
        selected_columns.push(format!("{expression} AS {}", quote_identifier(&link.alias)));
        if need_current {
            selected_columns.push(format!("current_row.{} AS {}",
                quote_identifier(&link.version_column), quote_identifier(&format!("__current{}", link.alias))));
        }
    }
    let held = suspension_sql(plan.resolved.schema_id, plan.resolved.table_definition_id, "current_row.id");
    let saved = if !need_saved_version {
        held.clone()
    } else {
        format!("CASE WHEN saved_row_saved_version.id IS NULL THEN {held}
                      ELSE saved_row_saved_version.snapshot -> '$suspended_lookups' END")
    };
    selected_columns.push(format!("{saved} AS __suspended"));
    if need_current {
        selected_columns.push(format!("{held} AS __current__suspended"));
    }
    if has_links {
        let copied = crate::catalog::shared::link_paths::copied_positions_sql(
            plan.resolved.table_definition_id, "current_row.id",
        );
        let positions = if !need_saved_version {
            copied.clone()
        } else {
            format!("CASE WHEN saved_row_saved_version.id IS NULL THEN {copied}
                          ELSE saved_row_saved_version.snapshot -> '$link_positions' END")
        };
        selected_columns.push(format!("{positions} AS __positions"));
        if need_current {
            selected_columns.push(format!("{copied} AS __current__positions"));
        }
    }
    let selected_public_columns = selected_link_columns(plan, include_full_data);
    let currency_columns = plan
        .column_mappings
        .iter()
        .filter_map(|mapping| mapping.row_currency.currency_key().map(|key| (key, &mapping.row_currency)))
        .collect::<Vec<_>>();
    let mut seen_currencies = HashSet::new();
    for (currency_column, row_currency) in currency_columns {
        if !seen_currencies.insert(currency_column) { continue; }
        let alias = crate::column_types::row_currency::currency_alias(currency_column);
        let current = crate::column_types::row_currency::currency_sql(row_currency, "current_row.", &plan.currency_sources)?.unwrap();
        selected_columns.push(if !need_saved_version {
            format!("{current} AS {}", quote_identifier(&alias))
        } else {
            format!(
                "CASE WHEN requested.saved_version = 0 THEN {current} ELSE {} END AS {}",
                crate::column_types::row_currency::currency_sql(row_currency, "saved_row.", &plan.currency_sources)?.unwrap(),
                quote_identifier(&alias)
            )
        });
        if need_current {
            selected_columns.push(format!(
                "{current} AS {}",
                quote_identifier(&format!("__current{alias}"))
            ));
        }
    }
    for (index, column_name) in selected_public_columns.iter().enumerate() {
        let mapping = plan
            .column_mappings
            .iter()
            .find(|mapping| mapping.display_name == *column_name);
        let physical_name = mapping
            .map(|mapping| mapping.physical_name.as_str())
            .unwrap_or(column_name);
        let saved_cast = if plan.text_storage_columns.contains(physical_name) {
            "::TEXT"
        } else {
            ""
        };
        let physical_name = quote_identifier(physical_name);
        let saved_value = if !need_saved_version {
            format!("current_row.{physical_name}")
        } else {
            format!(
                "CASE WHEN requested.saved_version = 0 THEN current_row.{physical_name} ELSE saved_row.{physical_name}{saved_cast} END"
            )
        };
        let current_value = format!("current_row.{physical_name}");
        let native_value = mapping.is_some_and(|mapping| reads_natively(&mapping.field_type));
        if native_value {
            selected_columns.push(format!("{saved_value} AS \"__saved_{index}\""));
            if need_current {
                selected_columns.push(format!("{current_value} AS \"__current_{index}\""));
            }
        } else {
            selected_columns.push(format!(
                "COALESCE(({saved_value})::TEXT, '') AS \"__saved_{index}\""
            ));
            if need_current {
                selected_columns.push(format!(
                    "COALESCE(({current_value})::TEXT, '') AS \"__current_{index}\""
                ));
            }
        }
    }
    let retirement_join = plan.retirement_relation.as_ref().map(|relation| {
        format!(" LEFT JOIN {relation} __retirement ON __retirement.id = requested.id")
    }).unwrap_or_default();
    let sql = if all_live {
        format!(
            "WITH requested AS (SELECT * FROM UNNEST($1::BIGINT[], $2::BIGINT[]) AS input(id, saved_version))
             SELECT {} FROM requested JOIN {} current_row ON current_row.id = requested.id{retirement_join}",
            selected_columns.join(", "), plan.qualified_table,
        )
    } else if plan.history == HistoryPolicy::CurrentOnly {
        format!(
            "WITH requested AS (SELECT * FROM UNNEST($1::BIGINT[], $2::BIGINT[]) AS input(id, saved_version))
             SELECT {} FROM requested JOIN {} current_row ON current_row.id = requested.id{retirement_join}
             WHERE requested.saved_version = 0 OR requested.saved_version = current_row.version",
            selected_columns.join(", "), plan.qualified_table,
        )
    } else {
        format!(
            "WITH requested AS (\
             SELECT * FROM UNNEST($1::BIGINT[], $2::BIGINT[]) AS input(id, saved_version)\
         ) \
         SELECT {} \
         FROM requested \
         JOIN {} current_row ON current_row.id = requested.id {}{retirement_join} \
         WHERE requested.saved_version = 0 OR saved_row.id IS NOT NULL",
            selected_columns.join(", "),
            plan.qualified_table,
            plan.at_version,
        )
    };
    let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(ids)
        .bind(versions)
        .fetch_all(db_pool)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Batch linked-row lookup failed: {error}"))
        })?;
    struct PendingBatchedRow {
        id: i64,
        saved_version: i64,
        current_version: i64,
        current_revision: i64,
        current_deleted: bool,
        current_retired: bool,
        saved_data: HashMap<String, String>,
        saved_suspended: bool,
        current_data: Option<HashMap<String, String>>,
        current_suspended: bool,
        saved_link_versions: HashMap<String, LinkRead>,
        current_link_versions: HashMap<String, LinkRead>,
    }
    let mut pending = Vec::with_capacity(rows.len());
    for row in rows {
        let id: i64 = row.try_get("__requested_id").map_err(plan_row_error)?;
        let saved_version: i64 = row.try_get("__saved_version").map_err(plan_row_error)?;
        let current_version: i64 = row.try_get("__current_version").map_err(plan_row_error)?;
        let current_deleted: bool = row.try_get("__current_deleted").map_err(plan_row_error)?;
        let current_retired: bool = row.try_get("__current_retired").map_err(plan_row_error)?;
        if current_deleted && saved_version == current_version {
            continue;
        }
        let saved_data = decode_batched_row(
            &row,
            plan,
            &selected_public_columns,
            "__saved_",
            instants,
        )?;
        let saved_suspended = saved_version == 0
            && !row.try_get_raw("__suspended").map_err(plan_row_error)?.is_null();
        let (current_data, current_suspended, current_link_versions) =
            if !need_current || current_deleted || saved_version == 0 {
                (None, false, HashMap::new())
            } else {
                let current_data = decode_batched_row(
                    &row,
                    plan,
                    &selected_public_columns,
                    "__current_",
                    instants,
                )?;
                let current_suspended = !row
                    .try_get_raw("__current__suspended")
                    .map_err(plan_row_error)?
                    .is_null();
                let current_link_versions = read_link_versions(&row, plan, "__current", false)?;
                (Some(current_data), current_suspended, current_link_versions)
            };
        pending.push(PendingBatchedRow {
            id,
            saved_version,
            current_version,
            current_revision: row.try_get("__current_revision").map_err(plan_row_error)?,
            current_deleted,
            current_retired,
            saved_data,
            saved_suspended,
            current_data,
            current_suspended,
            saved_link_versions: read_link_versions(&row, plan, "", saved_version != 0)?,
            current_link_versions,
        });
    }
    if !plan.value_bindings.is_empty() && !pending.is_empty() {
        let mut to_expose: Vec<(i64, &mut HashMap<String, String>)> =
            Vec::with_capacity(pending.len() * 2);
        for item in &mut pending {
            to_expose.push((item.id, &mut item.saved_data));
            if let Some(current_data) = item.current_data.as_mut() {
                to_expose.push((item.id, current_data));
            }
        }
        plan.value_bindings
            .expose_outputs(db_pool, profile_name, &mut to_expose)
            .await?;
    }
    let row_display_columns = public_row_display_columns(plan);
    let mut loaded = HashMap::with_capacity(pending.len());
    for mut item in pending {
        crate::catalog::shared::option_aliases::expose_output_aliases(
            &mut item.saved_data,
            &plan.option_aliases,
        );
        item.saved_data
            .retain(|name, _| plan.column_visibility.is_visible(name));
        let saved_display_values = display_values(&item.saved_data, &row_display_columns);
        let saved = GetTableDataResponse {
            data: item.saved_data,
            row_display_values: saved_display_values,
            row_display_columns: row_display_columns.clone(),
            resolved_links: HashMap::new(),
            row_version: if item.saved_version == 0 {
                item.current_version
            } else {
                item.saved_version
            },
            module_records: Vec::new(),
            navigation: None,
            value_overrides: Vec::new(),
            owned_children: None,
            lookups_suspended: item.saved_suspended,
        };
        let current = item.current_data.map(|mut current_data| {
            crate::catalog::shared::option_aliases::expose_output_aliases(
                &mut current_data,
                &plan.option_aliases,
            );
            current_data.retain(|name, _| plan.column_visibility.is_visible(name));
            GetTableDataResponse {
                row_display_values: display_values(&current_data, &row_display_columns),
                data: current_data,
                row_display_columns: row_display_columns.clone(),
                resolved_links: HashMap::new(),
                row_version: item.current_version,
                module_records: Vec::new(),
                navigation: None,
                value_overrides: Vec::new(),
                owned_children: None,
                lookups_suspended: item.current_suspended,
            }
        });
        loaded.insert(
            (item.id, item.saved_version),
            BatchedLinkRow {
                saved,
                current,
                current_version: item.current_version,
                ledger_columns: plan.ledger_columns.clone(),
                current_revision: item.current_revision,
                current_deleted: item.current_deleted,
                current_retired: item.current_retired,
                saved_link_versions: item.saved_link_versions,
                current_link_versions: item.current_link_versions,
            },
        );
    }
    Ok(loaded)
}

pub(crate) fn read_link_versions(
    row: &sqlx::postgres::PgRow,
    plan: &TableReadPlan,
    prefix: &str,
    historical: bool,
) -> Result<HashMap<String, LinkRead>, Status> {
    if plan.link_columns.is_empty() {
        return Ok(HashMap::new());
    }
    let held = row.try_get::<Option<serde_json::Value>, _>(format!("{prefix}__suspended").as_str())
        .map_err(plan_row_error)?;
    let positions = row.try_get::<Option<serde_json::Value>, _>(format!("{prefix}__positions").as_str())
        .map_err(plan_row_error)?;
    let mut versions = HashMap::new();
    for link in &plan.link_columns {
        let version = row.try_get::<Option<i64>, _>(format!("{prefix}{}", link.alias).as_str()).map_err(plan_row_error)?;
        if let Some(version) = version {
            let key = link.version_column.as_str();
            let held_version = held.as_ref().and_then(|values| values["$links"][key].as_i64());
            let version = held_version.unwrap_or(version);
            let position = held.as_ref().and_then(|values| values["$link_positions"].get(key))
                .or_else(|| {
                    if link.mode == LinkMode::Copied || historical {
                        positions.as_ref()?.get(key)
                    } else {
                        None
                    }
                })
                .filter(|value| value["version"].as_i64() == Some(version));
            let label = held.as_ref().and_then(|values| values["$labels"].get(key))
                .or_else(|| position.and_then(|value| value.get("label")))
                .map(|parts| serde_json::from_value(parts.clone())).transpose().map_err(crate::error::internal)?;
            let cells = position.and_then(|value| value.get("cells"))
                .map(|fields| serde_json::from_value(fields.clone())).transpose()
                .map_err(crate::error::data_loss)?.unwrap_or_default();
            let versioned = position.and_then(|value| value.get("versioned"))
                .map(|names| serde_json::from_value(names.clone())).transpose().map_err(crate::error::data_loss)?;
            versions.insert(link.display_name.clone(), LinkRead { version, label, held: held_version.is_some(), cells, versioned });
        }
    }
    Ok(versions)
}

fn decode_batched_row(
    row: &sqlx::postgres::PgRow,
    plan: &TableReadPlan,
    selected_public_columns: &[String],
    alias_prefix: &str,
    instants: InstantText<'_>,
) -> Result<HashMap<String, String>, Status> {
    let mut data = HashMap::new();
    for (index, column_name) in selected_public_columns.iter().enumerate() {
        let alias = format!("{alias_prefix}{index}");
        let mapping = plan
            .column_mappings
            .iter()
            .find(|mapping| mapping.display_name == *column_name);
        // The saved version and the current one each carry their own currency.
        let current_currency = mapping
            .and_then(|mapping| mapping.row_currency.currency_key())
            .filter(|_| alias_prefix == "__current_");
        let currency = match current_currency {
            Some(currency_column) => row
                .try_get::<Option<String>, _>(
                    format!(
                        "__current{}",
                        crate::column_types::row_currency::currency_alias(currency_column)
                    )
                    .as_str(),
                )
                .map_err(crate::error::internal)?,
            None => row_money_currency(row, mapping)?,
        };
        let value = column_text(
            row,
            &alias,
            column_name,
            mapping.map(|mapping| &mapping.field_type),
            currency.as_deref(),
            instants,
        )?;
        data.insert(column_name.clone(), value);
    }
    expose_source_currencies(row, &plan.column_mappings, &mut data, if alias_prefix == "__current_" { "__current" } else { "" })?;
    Ok(data)
}

fn expose_source_currencies(
    row: &sqlx::postgres::PgRow,
    columns: &[TableColumnMapping],
    data: &mut HashMap<String, String>,
    prefix: &str,
) -> Result<(), Status> {
    for (field, key) in crate::column_types::row_currency::source_currency_fields(columns) {
        if !columns.iter().any(|column| column.row_currency.source_currency_field() == Some(field) && data.contains_key(&column.display_name)) {
            continue;
        }
        let alias = format!("{prefix}{}", crate::column_types::row_currency::currency_alias(key));
        let currency = row.try_get::<Option<String>, _>(alias.as_str()).map_err(crate::error::internal)?;
        data.insert(field.to_owned(), currency.unwrap_or_default());
    }
    Ok(())
}

fn public_row_display_columns(plan: &TableReadPlan) -> Vec<String> {
    plan.row_display_columns
        .iter()
        .map(|column| plan.value_bindings.expose_name(column).to_string())
        .filter(|column| plan.column_visibility.is_visible(column))
        .collect()
}

fn display_values(data: &HashMap<String, String>, columns: &[String]) -> Vec<String> {
    columns
        .iter()
        .map(|column| data.get(column).cloned().unwrap_or_default())
        .collect()
}

pub(crate) fn decode_column_value(
    row: &sqlx::postgres::PgRow,
    sql_alias: &str,
    public_name: &str,
    mapping: Option<&TableColumnMapping>,
    user_timezone: &str,
) -> Result<String, Status> {
    let currency = row_money_currency(row, mapping)?;
    column_text(
        row,
        sql_alias,
        public_name,
        mapping.map(|mapping| &mapping.field_type),
        currency.as_deref(),
        InstantText::UserZone(user_timezone),
    )
}

/// The currency to spell a column in on this row.
fn row_money_currency(
    row: &sqlx::postgres::PgRow,
    mapping: Option<&TableColumnMapping>,
) -> Result<Option<String>, Status> {
    let Some(mapping) = mapping else {
        return Ok(None);
    };
    crate::column_types::row_currency::currency_on_row(
        row,
        &mapping.field_type,
        mapping.currency.as_deref(),
        &mapping.row_currency,
    )
}

async fn load_table_data_payload_with_plan(
    db_pool: &DatabaseContext,
    read_plans: &crate::catalog::shared::read_plan_cache::ReadPlans,
    readable_link_targets: Option<&HashSet<i64>>,
    profile_name: &str,
    plan: &TableReadPlan,
    record_id: i64,
    requested_version: i64,
    user_timezone: &str,
) -> Result<LoadedRowPayload, Status> {
    if requested_version < 0 {
        return Err(crate::i18n::status(
            tonic::Code::NotFound,
            "server-60de363f3674",
        ));
    }
    let (selected_version, is_saved_version) = if requested_version == 0 {
        (None, false)
    } else {
        let version_sql = format!(
            "SELECT version, deleted, EXISTS (
                 SELECT 1 FROM table_row_versions saved
                 WHERE saved.table_definition_id = $3 AND saved.source_row_id = current_source.id
                   AND saved.version_number = $2
             ) AS saved FROM {} current_source WHERE id = $1",
            plan.base_read_sql,
        );
        let current_row = sqlx::query(sqlx::AssertSqlSafe(version_sql))
            .bind(record_id)
            .bind(requested_version)
            .bind(plan.resolved.table_definition_id)
            .fetch_optional(db_pool)
            .await
            .map_err(|e| crate::error::internal(format!("Version lookup error: {e}")))?
            .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-60de363f3674"))?;
        let current_version: i64 = current_row
            .try_get("version")
            .map_err(|e| crate::error::internal(format!("Version read error: {e}")))?;
        let current_deleted: bool = current_row
            .try_get("deleted")
            .map_err(|e| crate::error::internal(format!("Deleted state read error: {e}")))?;
        // A consumer may already have pinned a generation that remains locked.
        let is_saved_version = requested_version != current_version
            || current_row.try_get::<bool, _>("saved").map_err(plan_row_error)?;
        if is_saved_version && plan.history == HistoryPolicy::CurrentOnly {
            return Err(crate::i18n::status(
                tonic::Code::NotFound,
                "server-2f4d5c7ed060",
            ));
        }
        if current_deleted && !is_saved_version {
            return Err(crate::i18n::status(
                tonic::Code::NotFound,
                "server-60de363f3674",
            ));
        }
        (Some(requested_version), is_saved_version)
    };
    let frozen_current = requested_version != 0 && plan.history == HistoryPolicy::ManagedVersions;
    let qualifier = if is_saved_version || frozen_current { "restored." } else { "current_source." };
    let mut select_columns = plan
        .all_column_names
        .iter()
        .map(|name| {
            if let Some(mapping) = plan
                .column_mappings
                .iter()
                .find(|mapping| mapping.display_name == *name)
            {
                if reads_natively(&mapping.field_type) {
                    format!(
                        "{}{} AS {}",
                        qualifier,
                        quote_identifier(&mapping.physical_name),
                        quote_identifier(&mapping.display_name)
                    )
                } else {
                    format!(
                        "COALESCE({}{}::TEXT, '') AS {}",
                        qualifier,
                        quote_identifier(&mapping.physical_name),
                        quote_identifier(&mapping.display_name)
                    )
                }
            } else {
                let quoted = quote_identifier(name);
                format!("COALESCE({qualifier}{quoted}::TEXT, '') AS {quoted}")
            }
        })
        .collect::<Vec<_>>();
    if selected_version.is_none() {
        select_columns.push("current_source.version AS __row_version".to_owned());
    }
    for link in &plan.link_columns {
        select_columns.push(format!(
            "{qualifier}{} AS {}",
            quote_identifier(&link.version_column),
            quote_identifier(&link.alias),
        ));
    }
    select_columns.extend(crate::column_types::row_currency::currency_select_items(
        plan.column_mappings.iter(),
        qualifier,
        &plan.currency_sources,
    )?);
    let held = if is_saved_version {
        "(saved_snapshot.snapshot -> '$suspended_lookups')".to_owned()
    } else {
        suspension_sql(plan.resolved.schema_id, plan.resolved.table_definition_id, "current_source.id")
    };
    select_columns.push(format!("{held} AS __suspended"));
    if !plan.link_columns.is_empty() {
        let positions = if is_saved_version {
            "(saved_snapshot.snapshot -> '$link_positions')".to_owned()
        } else {
            crate::catalog::shared::link_paths::copied_positions_sql(plan.resolved.table_definition_id, "current_source.id")
        };
        select_columns.push(format!("{positions} AS __positions"));
    }
    if is_saved_version {
        select_columns.push("saved_snapshot.snapshot -> '$value_overrides' AS __value_overrides".to_owned());
    } else {
        select_columns.push(format!(
            "EXISTS (SELECT 1 FROM table_row_value_overrides __ov
             WHERE __ov.table_definition_id = {} AND __ov.row_id = current_source.id) AS __has_value_overrides",
            plan.resolved.table_definition_id,
        ));
    }
    let columns_clause = select_columns.join(", ");

    let sql = if is_saved_version {
        format!(
            "SELECT {} FROM table_row_versions saved_snapshot \
             CROSS JOIN LATERAL {} restored \
             WHERE saved_snapshot.source_row_id = $1 AND saved_snapshot.table_definition_id = $2 \
               AND saved_snapshot.version_number = $3",
            columns_clause, plan.snapshot_source,
        )
    } else if frozen_current {
        format!(
            "SELECT {} FROM {} current_source CROSS JOIN LATERAL {} restored WHERE current_source.id = $1 AND current_source.deleted = false",
            columns_clause, plan.qualified_table, plan.current_snapshot_source,
        )
    } else {
        format!(
            "SELECT {} FROM {} current_source WHERE id = $1 AND deleted = false",
            columns_clause, plan.qualified_table,
        )
    };

    let mut query = sqlx::query(sqlx::AssertSqlSafe(sql));
    if is_saved_version {
        query = query
            .bind(record_id)
            .bind(plan.resolved.table_definition_id)
            .bind(selected_version.unwrap());
    } else {
        query = query.bind(record_id);
    }
    let row_result = query.fetch_one(db_pool).await;

    let row = match row_result {
        Ok(row) => row,
        Err(sqlx::Error::RowNotFound) => {
            return Err(crate::i18n::status(
                tonic::Code::NotFound,
                "server-60de363f3674",
            ));
        }
        Err(e) => {
            if let Some(db_err) = e.as_database_error() {
                if db_err.code() == Some(std::borrow::Cow::Borrowed("42P01")) {
                    return Err(crate::error::internal(format!(
                        "Table '{}' is defined but does not physically exist in the database as {}",
                        plan.resolved.table_name, plan.qualified_table
                    )));
                }
            }
            return Err(crate::error::internal(format!("Database error: {}", e)));
        }
    };
    let selected_version = match selected_version {
        Some(version) => version,
        None => row.try_get::<i64, _>("__row_version").map_err(plan_row_error)?,
    };

    let mut data = HashMap::new();
    for column_name in &plan.all_column_names {
        let mapping = plan
            .column_mappings
            .iter()
            .find(|mapping| mapping.display_name == *column_name);
        let value = decode_column_value(&row, column_name, column_name, mapping, user_timezone)?;
        data.insert(column_name.clone(), value);
    }
    let mut links = Vec::new();
    expose_source_currencies(&row, &plan.column_mappings, &mut data, "")?;
    let mut reads = read_link_versions(&row, plan, "", is_saved_version)?;
    for link in &plan.link_columns {
        if let Some(read) = reads.remove(&link.display_name) {
            let id = data
                .get(&link.display_name)
                .and_then(|value| value.parse::<i64>().ok())
                .ok_or_else(|| {
                    crate::error::internal(format!(
                        "Stored link '{}' does not contain a valid row id",
                        link.display_name
                    ))
                })?;
            links.push(StoredLink {
                display_name: link.display_name.clone(),
                target: link.target.clone(),
                id,
                mode: if requested_version == 0 && !read.held { link.mode } else { LinkMode::Copied },
                read,
            });
        }
    }
    plan.value_bindings
        .expose_output(db_pool, profile_name, record_id, &mut data)
        .await?;
    crate::catalog::shared::option_aliases::expose_output_aliases(&mut data, &plan.option_aliases);
    data.retain(|name, _| plan.column_visibility.is_visible(name));
    links.retain(|link| plan.column_visibility.is_visible(&link.display_name));
    let mut row_display_columns = public_row_display_columns(plan);
    let mut row_display_values = display_values(&data, &row_display_columns);
    if plan.conversion_proof {
        if let Some(column) = plan.column_mappings.iter().find(|column| column.physical_name == "selected_by_user_id") {
            if let Some(id) = data.get(&column.display_name).filter(|id| !id.is_empty()) {
                let user_id = uuid::Uuid::parse_str(id)
                    .map_err(|error| crate::error::internal(format!("Invalid conversion selector: {error}")))?;
                let username: Option<String> = sqlx::query_scalar!("SELECT username FROM users WHERE id = $1", user_id)
                    .fetch_optional(db_pool)
                    .await
                    .map_err(|error| crate::error::internal(format!("Conversion selector lookup failed: {error}")))?;
                row_display_columns.push(column.display_name.clone());
                row_display_values.push(username.unwrap_or_else(|| id.clone()));
            }
        }
    }

    // Never mix the current override author, mode or source into an old version.
    let mut value_overrides = if is_saved_version {
        let saved: Option<sqlx::types::Json<Vec<super::value_overrides::SavedOverride>>> =
            row.try_get("__value_overrides").map_err(plan_row_error)?;
        let mut warnings = Vec::new();
        for entry in saved.into_iter().flat_map(|entries| entries.0) {
            let Some(column) = plan.column_mappings.iter().find(|c| c.id == entry.column_id) else { continue };
            let Some(actual) = data.get(&column.display_name) else { continue };
            let mut warning = entry.warning;
            warning.column = column.display_name.clone();
            warning.actual_value = actual.clone();
            if let Some((table, field)) = entry.copied_from {
                // A manual clear stays manual even when access to the
                // underlying copy was revoked after this version was saved.
                let allowed = readable_link_targets.is_none_or(|ids| ids.contains(&table));
                let source = links.iter().find(|link| link.target.table_definition_id == table);
                let visible = if let Some(link) = source.filter(|_| allowed) {
                    let target = read_plans.load(table, || load_table_read_plan(db_pool, link.target.clone())).await?;
                    target.column_mappings.iter().any(|c| c.id == field && target.column_visibility.is_visible(&c.display_name))
                } else {
                    false
                };
                if !visible { warning.expected_value.clear() }
            }
            warnings.push(warning);
        }
        warnings
    } else if row.try_get::<bool, _>("__has_value_overrides").map_err(plan_row_error)? {
        let mut connection = db_pool.acquire().await.map_err(crate::error::internal)?;
        super::value_overrides::warnings(&mut connection, plan.resolved.table_definition_id, record_id)
            .await?
    } else {
        Vec::new()
    };
    value_overrides.retain(|warning| plan.column_visibility.is_visible(&warning.column));

    Ok(LoadedRowPayload {
        response: GetTableDataResponse {
            data,
            row_display_values,
            row_display_columns,
            resolved_links: HashMap::new(),
            row_version: selected_version,
            module_records: Vec::new(),
            navigation: None,
            value_overrides,
            owned_children: None,
            lookups_suspended: requested_version == 0 && !row.try_get_raw("__suspended").map_err(plan_row_error)?.is_null(),
        },
        links,
    })
}

pub(crate) fn unavailable_link(id: i64) -> ResolvedTableLink {
    ResolvedTableLink {
        id,
        saved: None,
        status: ResolvedTableLinkStatus::Unavailable as i32,
        newer: None,
    }
}

fn restricted_link_version(
    version: i64,
    response: GetTableDataResponse,
) -> ResolvedTableLinkVersion {
    let row_display_columns = response.row_display_columns;
    let display_columns = row_display_columns.iter().cloned().collect::<HashSet<_>>();
    let data = response
        .data
        .into_iter()
        .filter(|(column, _)| display_columns.contains(column))
        .collect();
    ResolvedTableLinkVersion {
        version,
        data,
        row_display_values: response.row_display_values,
        row_display_columns,
    }
}

fn changed_link_fields(
    saved: &HashMap<String, String>,
    current: &HashMap<String, String>,
) -> Vec<String> {
    saved
        .keys()
        .chain(current.keys())
        .filter(|column| !matches!(column.as_str(), "id" | "deleted" | "row_revision"))
        .collect::<BTreeSet<_>>()
        .into_iter()
        .filter(|column| saved.get(*column) != current.get(*column))
        .cloned()
        .collect()
}

#[cfg(test)]
mod tests {
    use super::{quote_identifier, restricted_link_version, unavailable_link};
    use common::proto::kompress::tables_data::{GetTableDataResponse, ResolvedTableLinkStatus};
    use std::collections::HashMap;

    #[test]
    fn restricted_link_contains_only_configured_display_columns() {
        let response = GetTableDataResponse {
            data: HashMap::from([
                ("id".to_string(), "7".to_string()),
                ("name".to_string(), "ACME".to_string()),
                ("ico".to_string(), "12345678".to_string()),
                ("iban".to_string(), "SK00 SECRET".to_string()),
                ("phone".to_string(), "+421900000000".to_string()),
            ]),
            row_display_values: vec!["ACME".to_string(), "12345678".to_string()],
            row_display_columns: vec!["name".to_string(), "ico".to_string()],
            resolved_links: HashMap::new(),
            row_version: 3,
            module_records: Vec::new(),
            navigation: None,
            value_overrides: Vec::new(),
            owned_children: None,
            lookups_suspended: false,
        };

        let restricted = restricted_link_version(2, response);

        assert_eq!(restricted.version, 2);
        assert_eq!(restricted.row_display_columns, ["name", "ico"]);
        assert_eq!(restricted.row_display_values, ["ACME", "12345678"]);
        assert_eq!(restricted.data.len(), 2);
        assert_eq!(restricted.data["name"], "ACME");
        assert_eq!(restricted.data["ico"], "12345678");
        assert!(!restricted.data.contains_key("iban"));
        assert!(!restricted.data.contains_key("phone"));
        assert!(!restricted.data.contains_key("id"));
    }

    #[test]
    fn unavailable_link_keeps_its_foreign_key_without_row_data() {
        let link = unavailable_link(7);

        assert_eq!(link.id, 7);
        assert_eq!(link.status, ResolvedTableLinkStatus::Unavailable as i32);
        assert!(link.saved.is_none());
        assert!(link.newer.is_none());
    }

    #[test]
    fn display_aliases_are_quoted_as_sql_identifiers() {
        assert_eq!(
            quote_identifier(r#"Total"; DROP TABLE rows; --"#),
            r#""Total""; DROP TABLE rows; --""#
        );
    }
}
