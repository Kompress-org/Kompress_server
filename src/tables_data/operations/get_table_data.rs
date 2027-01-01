use crate::catalog::shared::schema_qualifier::quote_identifier;
use crate::catalog::shared::link_paths::suspension_sql;
use crate::db::DatabaseContext;
// src/tables_data/operations/get_table_data.rs

use crate::catalog::shared::column_mapping::TableColumnMapping;
use crate::catalog::shared::column_mapping::{load_table_column_mappings, ordered_display_names};
use crate::catalog::shared::table_resolution::ResolvedTable;
use crate::column_types::column_text::{column_text, reads_natively};
use crate::column_types::temporal::InstantText;
use common::proto::kompress::table_definition::{ColumnDefinition, LinkMode};
use common::proto::kompress::tables_data::{
    GetTableDataRequest, GetTableDataResponse, ResolvedLinkValues, ResolvedTableLink,
    ResolvedTableLinkStatus, ResolvedTableLinkUpdate,
};
use common::system_column::LEADING_SYSTEM_COLUMNS;
use sqlx::{Row, ValueRef};
use std::collections::{BTreeSet, HashMap, HashSet};
use tonic::Status;

use crate::capabilities::ValueBindings;
use super::link_positions::LinkPosition;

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
    let GetTableDataRequest { profile_name, table_name, id: record_id } = request;
    let read_plans = crate::catalog::shared::read_plan_cache::read(db_pool).await;
    crate::catalog::shared::table_resolution::require_data_scope(db_pool, &profile_name).await?;
    let resolved = crate::catalog::shared::table_resolution::resolve_visible_table(
        db_pool,
        &profile_name,
        &table_name,
    )
    .await?;
    load_table_data_with_resolved(
        db_pool,
        &read_plans,
        profile_name,
        resolved,
        record_id,
        user_timezone,
        readable_link_targets,
    )
    .await
}

pub(crate) async fn load_table_data_with_resolved(
    db_pool: &DatabaseContext,
    read_plans: &crate::catalog::shared::read_plan_cache::ReadPlans,
    profile_name: String,
    resolved: ResolvedTable,
    record_id: i64,
    user_timezone: &str,
    readable_link_targets: Option<&HashSet<i64>>,
) -> Result<GetTableDataResponse, Status> {
    let source_plan = read_plans
        .load(resolved.table_definition_id, || {
            load_table_read_plan(db_pool, resolved)
        })
        .await?;
    let source_table_id = source_plan.resolved.table_definition_id;
    let review = super::record_versions::capture::review_token(
        db_pool, &profile_name, source_table_id, record_id, readable_link_targets,
    ).await?;
    let mut loaded = load_table_data_payload_with_plan(
        db_pool,
        &profile_name,
        &source_plan,
        record_id,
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
    let names = labels.links(&source_plan, &[&loaded.response.data], &[versions], Labelled::Display, crate::catalog::shared::link_paths::MAX_DEPTH, false).await?;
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

    let mut nested = NestedLinks {
        labels: &labels, readable: readable_link_targets, live: HashMap::new(),
    };
    let mut pending_by_target = HashMap::<i64, (ResolvedTable, Vec<(StoredLink, i64)>)>::new();
    for link in loaded.links {
        let id = link.id;
        pending_by_target
            .entry(link.target.table_definition_id)
            .or_insert_with(|| (link.target.clone(), Vec::new()))
            .1
            .push((link, id));
    }

    for (target_table_id, (target, pending_links)) in pending_by_target {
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
            .map(|(_, id)| (*id, 0))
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

        for (link, id) in pending_links {
            if link.mode == LinkMode::Copied && link.read.position.is_none() {
                // A missing or mismatched acceptance must never expose the
                // newly referenced live record as if it were the saved copy.
                loaded.response.resolved_links.insert(link.display_name, unavailable_link(id));
                continue;
            }
            let Some(saved) = batched_rows.get(&(id, 0)) else {
                // A module may physically remove its row. The copy still
                // belongs to the reader of the source and target tables.
                let value = if target_readable && let Some(pin) = &link.read.position {
                    let column = source_plan.link_columns.iter().find(|c| c.display_name == link.display_name)
                        .ok_or_else(|| crate::error::data_loss("Missing link definition"))?;
                    let accepted = nested.captured_row(column, pin).await?;
                    ResolvedTableLink {
                        id, effective: Some(accepted.clone()), accepted: Some(accepted), available_update: None,
                        status: ResolvedTableLinkStatus::Deleted as i32,
                    }
                } else {
                    unavailable_link(id)
                };
                loaded.response.resolved_links.insert(link.display_name, value);
                continue;
            };
            // Use the live row for the public shape and the comparison side.
            // Every value of an accepted copy comes from its own position.
            let mut resolved = saved.saved.clone();
            if let Some(position) = &link.read.position {
                apply_position(
                    db_pool, &profile_name, &mut resolved, position, &target_plan, InstantText::UserZone(user_timezone),
                ).await?;
            }
            if link.read.held && target_readable && let Some(label) = link.read.label {
                resolved.row_display_values = label;
            }
            let value = if target_readable {
                let revision = link.read.position.as_ref().map_or(saved.current_revision, |p| p.revision);
                let mut visible = link_values(resolved, revision);
                if let Some(position) = &link.read.position {
                    visible.links = nested.captured(&target_plan, position).await?;
                } else if link.mode == LinkMode::Lookup && !saved.current_deleted {
                    visible.live = true;
                    visible.links = nested.live_children(&target_plan, saved).await?;
                }
                let accepted = match &link.accepted {
                    Some(position) if link.read.position.as_ref() == Some(position) => Some(visible.clone()),
                    Some(position) => {
                        let mut accepted = saved.saved.clone();
                        apply_position(
                            db_pool, &profile_name, &mut accepted, position, &target_plan, InstantText::UserZone(user_timezone),
                        ).await?;
                        let mut accepted = link_values(accepted, position.revision);
                        accepted.links = nested.captured(&target_plan, position).await?;
                        Some(accepted)
                    }
                    None => None,
                };
                saved.resolve(id, visible, accepted, Review::Reference)
            } else {
                ResolvedTableLink {
                    id,
                    effective: Some(restricted_link_values(resolved)),
                    status: ResolvedTableLinkStatus::Restricted as i32,
                    available_update: None,
                    accepted: None,
                }
            };
            loaded.response.resolved_links.insert(link.display_name, value);
        }
    }

    // The form read uses several batched queries. Never issue a token for
    // a mixture of dependency states if one changed while the form loaded.
    if review.concurrent_write(db_pool).await? && review.token != super::record_versions::capture::review_token(
        db_pool, &profile_name, source_table_id, record_id, readable_link_targets,
    ).await?.token {
        return Err(crate::i18n::status(tonic::Code::Aborted, "server-version-stale"));
    }
    loaded.response.version_review_token = review.token;
    Ok(loaded.response)
}

#[derive(Clone, Debug)]
struct StoredLink {
    display_name: String,
    target: ResolvedTable,
    id: i64,
    read: LinkRead,
    accepted: Option<std::sync::Arc<LinkPosition>>,
    mode: LinkMode,
}

fn link_values(row: GetTableDataResponse, source_revision: i64) -> ResolvedLinkValues {
    ResolvedLinkValues {
        source_revision,
        data: row.data,
        row_display_values: row.row_display_values,
        row_display_columns: row.row_display_columns,
        links: HashMap::new(),
        live: false,
    }
}

async fn apply_position(
    db_pool: &DatabaseContext,
    profile: &str,
    resolved: &mut GetTableDataResponse,
    position: &LinkPosition,
    plan: &TableReadPlan,
    instants: InstantText<'_>,
) -> Result<(), Status> {
    if let Some(revision) = resolved.data.get_mut("row_revision") {
        *revision = position.revision.to_string();
    }
    if let Some(deleted) = resolved.data.get_mut("deleted") {
        *deleted = false.to_string();
    }
    let mut fields = HashMap::new();
    for column in &plan.column_mappings {
        let public = plan.value_bindings.expose_name(&column.display_name);
        if !resolved.data.contains_key(public) { continue }
        let Some(captured) = position.cells.get(&column.physical_name) else { continue };
        let output = match captured.read(column)? {
            crate::catalog::shared::cell::Cell::Temporal(text)
                if matches!(column.field_type, common::field_type::FieldType::Instant(_)) =>
                match instants {
                    InstantText::Canonical => text,
                    InstantText::UserZone(zone) => crate::column_types::temporal::format_timestamp_for_user(
                        text.parse().map_err(crate::error::data_loss)?, zone,
                    )?,
                },
            other => other.to_string(),
        };
        fields.insert(column.display_name.clone(), output);
        if let Some(field) = column.row_currency.source_currency_field() {
            fields.insert(field.to_owned(), captured.currency().unwrap_or_default().to_owned());
        }
    }
    // Expose module bindings (for example an account path) from the accepted
    // IDs. Only populate fields the caller was permitted to read.
    plan.value_bindings.expose_output(db_pool, profile, position.id, &mut fields).await?;
    crate::catalog::shared::option_aliases::expose_output_aliases(&mut fields, &plan.option_aliases);
    for (name, value) in &mut resolved.data {
        if !matches!(name.as_str(), "id" | "row_revision" | "deleted") {
            *value = fields.remove(name).unwrap_or_default();
        }
    }
    // Derive plain labels from the accepted fields under the current display
    // policy. For links within a label, use the captured nested label.
    let mut names = HashMap::new();
    for link in &plan.link_columns {
        if let Some(label) = position.links.get(&link.version_column).and_then(|pin| pin.label.as_ref()) {
            names.insert(link.display_name.clone(), label.clone());
        }
    }
    resolved.row_display_values = display_values(&resolved.data, &resolved.row_display_columns);
    resolved.row_display_values = crate::catalog::shared::link_paths::display_values(resolved, &names);
    Ok(())
}

/// Frozen navigation follows only the edges accepted with the parent.
/// A live lookup also supplies its immediate inputs for form calculations.
/// Batch those inputs by table, and never query through a restricted edge.
struct NestedLinks<'a> {
    labels: &'a LinkLabels<'a>,
    readable: Option<&'a HashSet<i64>>,
    live: HashMap<(i64, i64), BatchedLinkRow>,
}

impl NestedLinks<'_> {
    fn permitted(&self, parent: &TableReadPlan, link: &LinkColumnPlan) -> bool {
        parent.column_visibility.is_visible(&link.display_name)
            && (link.target.is_global || link.target.schema_name == self.labels.profile_name)
            && self.readable.is_none_or(|tables| tables.contains(&link.target.table_definition_id))
    }

    async fn captured(
        &self, parent: &TableReadPlan, position: &LinkPosition,
    ) -> Result<HashMap<String, ResolvedLinkValues>, Status> {
        let mut links = HashMap::new();
        for link in &parent.link_columns {
            if !self.permitted(parent, link) { continue }
            let Some(pin) = position.links.get(&link.version_column) else { continue };
            if pin.table != link.target.table_definition_id { continue }
            let child = Box::pin(self.captured_row(link, pin)).await?;
            links.insert(link.display_name.clone(), child);
        }
        Ok(links)
    }

    async fn captured_row(
        &self, link: &LinkColumnPlan, position: &LinkPosition,
    ) -> Result<ResolvedLinkValues, Status> {
        let labels = self.labels;
        let plan = labels.read_plans.load(position.table, || {
            load_table_read_plan(labels.db_pool, link.target.clone())
        }).await?;
        // Build the public shape from metadata. Never fetch the current
        // target to fill a missing or deleted field of a stored position.
        let mut data = HashMap::from([
            ("id".to_owned(), position.id.to_string()),
            ("row_revision".to_owned(), position.revision.to_string()),
            ("deleted".to_owned(), false.to_string()),
        ]);
        for column in &plan.column_mappings {
            let name = plan.value_bindings.expose_name(&column.display_name);
            if !plan.column_visibility.is_visible(name) { continue }
            data.insert(name.to_owned(), String::new());
            if let Some(field) = column.row_currency.source_currency_field()
                && plan.column_visibility.is_visible(field)
            {
                data.insert(field.to_owned(), String::new());
            }
        }
        let mut row = GetTableDataResponse {
            data,
            row_display_columns: public_row_display_columns(&plan),
            ..Default::default()
        };
        apply_position(labels.db_pool, labels.profile_name, &mut row, position, &plan, labels.instants).await?;
        let mut result = link_values(row, position.revision);
        result.links = self.captured(&plan, position).await?;
        Ok(result)
    }

    async fn live_children(
        &mut self, parent: &TableReadPlan, row: &BatchedLinkRow,
    ) -> Result<HashMap<String, ResolvedLinkValues>, Status> {
        let mut links = HashMap::new();
        let mut pending = HashMap::<i64, Vec<(&LinkColumnPlan, i64)>>::new();
        for link in &parent.link_columns {
            if !self.permitted(parent, link) { continue }
            let Some(read) = row.saved_link_versions.get(&link.display_name) else { continue };
            if let Some(pin) = &read.position {
                if pin.table != link.target.table_definition_id { continue }
                links.insert(link.display_name.clone(), self.captured_row(link, pin).await?);
            } else if link.mode == LinkMode::Lookup && !read.held
                && let Some(id) = row.saved.data.get(&link.display_name).and_then(|id| id.parse().ok())
            {
                pending.entry(link.target.table_definition_id).or_default().push((link, id));
            }
        }
        let labels = self.labels;
        for (table, group) in pending {
            let ids = group.iter().filter(|(_, id)| !self.live.contains_key(&(table, *id)))
                .map(|(_, id)| (*id, 0)).collect::<BTreeSet<_>>().into_iter().collect::<Vec<_>>();
            if !ids.is_empty() {
                let plan = labels.read_plans.load(table, || {
                    load_table_read_plan(labels.db_pool, group[0].0.target.clone())
                }).await?;
                let mut rows = load_link_rows_batch(
                    labels.db_pool, labels.profile_name, &plan, &ids, labels.instants, true,
                ).await?;
                labels.name_batched(&plan, &mut rows).await?;
                self.live.extend(rows.into_iter().map(|((id, _), row)| ((table, id), row)));
            }
            for (link, id) in group {
                if let Some(target) = self.live.get(&(table, id)).filter(|row| !row.current_deleted) {
                    let mut live = link_values(target.saved.clone(), target.current_revision);
                    live.live = true;
                    links.insert(link.display_name.clone(), live);
                }
            }
        }
        Ok(links)
    }
}

#[derive(Clone, Debug)]
pub(crate) struct LinkRead {
    pub(crate) label: Option<Vec<String>>,
    pub(crate) held: bool,
    position: Option<std::sync::Arc<LinkPosition>>,
}

#[derive(Clone)]
pub(crate) struct LinkColumnPlan {
    pub(crate) display_name: String,
    pub(crate) target: ResolvedTable,
    version_column: String,
    pub(crate) mode: LinkMode,
    alias: String,
}

#[derive(Clone)]
pub(crate) struct TableReadPlan {
    resolved: ResolvedTable,
    qualified_table: String,
    retirement_relation: Option<String>,
    conversion_proof: bool,
    column_mappings: Vec<TableColumnMapping>,
    all_column_names: Vec<String>,
    ledger_columns: std::sync::Arc<HashSet<String>>,
    pub(crate) row_display_columns: Vec<String>,
    pub(crate) link_columns: Vec<LinkColumnPlan>,
    value_bindings: ValueBindings,
    column_visibility: crate::capabilities::ColumnVisibility,
    option_aliases: crate::catalog::shared::option_aliases::OutputAliases,
    currency_sources: crate::column_types::row_currency::CurrencySources,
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

    let link_rows = sqlx::query!(
        r#"SELECT source_column.display_name, link.version_column_name, link.mode,
                  target.id AS target_table_id, target.table_name AS target_table_name,
                  target.is_global AS target_is_global,
                  target_schema.id AS target_schema_id,
                  target_schema.name AS target_schema_name
           FROM table_definition_links link
           JOIN table_definition_columns source_column ON source_column.id = link.column_id
           JOIN table_definitions target ON target.id = link.linked_table_id AND target.deleted = FALSE
           JOIN schemas target_schema ON target_schema.id = target.schema_id
           WHERE link.source_table_id = $1
           ORDER BY source_column.ordinal"#,
        resolved.table_definition_id,
    )
    .fetch_all(db_pool)
    .await
    .map_err(|error| crate::error::internal(format!("Link version lookup error: {error}")))?;
    let link_columns = link_rows
        .into_iter()
        .enumerate()
        .map(|(index, row)| {
            Ok(LinkColumnPlan {
                mode: crate::table_definition::models::parse_link_mode(row.mode)?,
                display_name: row.display_name,
                target: ResolvedTable {
                    schema_id: row.target_schema_id,
                    schema_name: row.target_schema_name,
                    table_definition_id: row.target_table_id,
                    table_name: row.target_table_name,
                    is_global: row.target_is_global,
                },
                version_column: row.version_column_name,
                alias: format!("__link_version_{index}"),
            })
        })
        .collect::<Result<Vec<_>, Status>>()?;
    let source =
        crate::catalog::shared::table_source::load(db_pool, resolved.table_definition_id).await?;
    let qualified_table = source.read_sql();
    // The binding is table metadata, not row data. Resolving it with the rest of
    // the plan avoids adding a binding metadata query per row.
    let value_bindings = crate::capabilities::registry()
        .load_value_bindings(db_pool, resolved.table_definition_id)
        .await?;
    let option_aliases = crate::catalog::shared::option_aliases::load_output_aliases(
        db_pool,
        resolved.table_definition_id,
    )
    .await?;

    let column_visibility = crate::capabilities::for_table(db_pool, resolved.table_definition_id)
        .await?
        .column_visibility(&resolved.table_name, &column_mappings)?;
    let retirement_relation = if source.has_retirement_columns() {
        let mut conn = db_pool.acquire().await.map_err(crate::error::internal)?;
        Some(crate::tables_data::RetirementView::load(&mut conn, resolved.table_definition_id, &source).await?.relation)
    } else {
        None
    };
    Ok(TableReadPlan {
        resolved,
        qualified_table,
        retirement_relation,
        conversion_proof: source.storage.as_ref().is_some_and(|storage| storage.relation == "conversions"),
        column_mappings,
        all_column_names,
        ledger_columns: std::sync::Arc::new(ledger_columns),
        row_display_columns,
        link_columns,
        value_bindings,
        column_visibility,
        option_aliases,
        currency_sources,
    })
}

fn plan_row_error(error: sqlx::Error) -> Status {
    crate::error::internal(format!("Invalid table read metadata: {error}"))
}

enum Review {
    Reference,
    RegistryOffer,
}

/// One current row, used to display a LOOKUP or compare an accepted copy.
pub(crate) struct BatchedLinkRow {
    pub(crate) saved: GetTableDataResponse,
    ledger_columns: std::sync::Arc<HashSet<String>>,
    formula_inputs: std::sync::Arc<Vec<(String, String)>>,
    pub(crate) current_revision: i64,
    pub(crate) current_deleted: bool,
    pub(crate) current_retired: bool,
    pub(crate) saved_link_versions: HashMap<String, LinkRead>,
}

impl BatchedLinkRow {
    /// A review shows the accepted data and compares it with this live row.
    pub(crate) async fn resolve_copy(
        &self, db_pool: &DatabaseContext, profile: &str, position: &LinkPosition, plan: &TableReadPlan,
    ) -> Result<ResolvedTableLink, Status> {
        let mut accepted = self.saved.clone();
        apply_position(db_pool, profile, &mut accepted, position, plan, InstantText::Canonical).await?;
        let accepted = link_values(accepted, position.revision);
        Ok(self.resolve(position.id, accepted.clone(), Some(accepted), Review::RegistryOffer))
    }

    fn resolve(
        &self,
        id: i64,
        effective: ResolvedLinkValues,
        accepted: Option<ResolvedLinkValues>,
        review: Review,
    ) -> ResolvedTableLink {
        let current = &self.saved;
        // Without a remembered acceptance the values in use are compared.
        let known = accepted.as_ref().unwrap_or(&effective);
        let changed_fields = changed_link_fields(&known.data, &current.data);
        let offer = |fields| Some(ResolvedTableLinkUpdate {
            source_revision: self.current_revision,
            data: current.data.clone(),
            row_display_values: current.row_display_values.clone(),
            changed_fields: fields,
        });
        let (status, available_update) = if self.current_deleted {
            (ResolvedTableLinkStatus::Deleted, None)
        } else if matches!(review, Review::RegistryOffer) && self.current_revision != known.source_revision {
            // The provider may have returned to accepted facts after an
            // intervening change. Its new generation is still reviewable.
            (ResolvedTableLinkStatus::Superseded, offer(changed_fields))
        } else if accepted.is_some() && self.only_movements(known, &changed_fields) {
            // Leave an explicit acceptance available without prompting for it.
            (ResolvedTableLinkStatus::Current, offer(Vec::new()))
        } else if changed_fields.is_empty() && known.row_display_values == current.row_display_values
            && (accepted.is_some() || self.current_revision == known.source_revision)
        {
            (ResolvedTableLinkStatus::Current, None)
        } else {
            (ResolvedTableLinkStatus::Superseded, offer(changed_fields))
        };
        ResolvedTableLink { id, effective: Some(effective), status: status as i32, available_update, accepted }
    }

    fn only_movements(&self, accepted: &ResolvedLinkValues, changed: &[String]) -> bool {
        let mut moved = changed.iter().filter(|name| self.ledger_columns.contains(*name))
            .cloned().collect::<HashSet<_>>();
        if moved.is_empty() {
            return false;
        }
        // Only a changed ledger column can start this walk. A price change,
        // manual override or unrelated calculation still requires review.
        loop {
            let count = moved.len();
            for (input, output) in self.formula_inputs.iter() {
                if moved.contains(input) && changed.contains(output) {
                    moved.insert(output.clone());
                }
            }
            if moved.len() == count {
                break;
            }
        }
        moved.len() == changed.len()
            && accepted.row_display_columns == self.saved.row_display_columns
            && accepted.row_display_values.len() == self.saved.row_display_values.len()
            && accepted.row_display_values.iter().zip(&self.saved.row_display_values)
                .enumerate().all(|(index, (old, new))| old == new
                    || accepted.row_display_columns.get(index).is_some_and(|name| moved.contains(name)))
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
    let mut selected_columns = vec![
        "requested.id AS __requested_id".to_string(),
        "requested.saved_version AS __saved_version".to_string(),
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
        selected_columns.push(format!("current_row.{column} AS {}", quote_identifier(&link.alias)));
    }
    let held = suspension_sql(plan.resolved.schema_id, plan.resolved.table_definition_id, "current_row.id");
    selected_columns.push(format!("public.read_link_positions({held} -> '$link_positions') AS __suspended"));
    let copied = crate::catalog::shared::link_paths::resolved_positions_sql(
        plan.resolved.table_definition_id, "current_row.id", false,
    );
    selected_columns.push(format!("{copied} AS __positions"));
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
        selected_columns.push(format!("{current} AS {}", quote_identifier(&alias)));
    }
    for (index, column_name) in selected_public_columns.iter().enumerate() {
        let mapping = plan
            .column_mappings
            .iter()
            .find(|mapping| mapping.display_name == *column_name);
        let physical_name = mapping
            .map(|mapping| mapping.physical_name.as_str())
            .unwrap_or(column_name);
        let value = format!("current_row.{}", quote_identifier(physical_name));
        let alias = quote_identifier(&format!("__field_{index}"));
        if mapping.is_some_and(|mapping| reads_natively(&mapping.field_type)) {
            selected_columns.push(format!("{value} AS {alias}"));
        } else {
            selected_columns.push(format!("COALESCE(({value})::TEXT, '') AS {alias}"));
        }
    }
    let retirement_join = plan.retirement_relation.as_ref().map(|relation| {
        format!(" LEFT JOIN {relation} __retirement ON __retirement.id = requested.id")
    }).unwrap_or_default();
    let sql = format!(
        "WITH requested AS (SELECT * FROM UNNEST($1::BIGINT[], $2::BIGINT[]) AS input(id, saved_version))
         SELECT {} FROM requested JOIN {} current_row ON current_row.id = requested.id{retirement_join}
         WHERE requested.saved_version = 0 OR requested.saved_version = current_row.row_revision",
        selected_columns.join(", "), plan.qualified_table,
    );
    let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(ids)
        .bind(versions)
        .fetch_all(db_pool)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Batch linked-row lookup failed: {error}"))
        })?;
    // Script edits do not invalidate cached table read plans. Read the
    // dependency edges once per batch of reviewable ledger references.
    let formula_inputs = std::sync::Arc::new(if include_full_data && !plan.ledger_columns.is_empty() {
        sqlx::query_as::<_, (String, String)>(
            "SELECT input.display_name, output.display_name
             FROM table_scripts script JOIN script_dependencies dep ON dep.script_id = script.id
             JOIN table_definition_columns input
               ON input.table_definition_id = $1 AND input.physical_name = dep.context_info->>'column'
             JOIN table_definition_columns output
               ON output.table_definition_id = $1 AND output.physical_name = script.target_column
             WHERE script.table_definitions_id = $1 AND script.enforcement = $2
               AND NOT EXISTS (
                   SELECT 1 FROM script_dependencies other WHERE other.script_id = script.id
                     AND (other.link_column_id IS NOT NULL OR other.dependency_type <> 'column_access')
               )",
        ).bind(plan.resolved.table_definition_id).bind(common::blueprint::ScriptEnforcement::Strict.as_db())
            .fetch_all(db_pool).await.map_err(crate::error::database)?
    } else {
        Vec::new()
    });
    let mut loaded = HashMap::new();
    for row in rows {
        let id: i64 = row.try_get("__requested_id").map_err(plan_row_error)?;
        let saved_version: i64 = row.try_get("__saved_version").map_err(plan_row_error)?;
        let current_revision: i64 = row.try_get("__current_revision").map_err(plan_row_error)?;
        let current_deleted: bool = row.try_get("__current_deleted").map_err(plan_row_error)?;
        let current_retired: bool = row.try_get("__current_retired").map_err(plan_row_error)?;
        if current_deleted && saved_version != 0 {
            continue;
        }
        let mut saved_data = decode_batched_row(
            &row,
            plan,
            &selected_public_columns,
            instants,
        )?;
        plan.value_bindings
            .expose_output(db_pool, profile_name, id, &mut saved_data)
            .await?;
        crate::catalog::shared::option_aliases::expose_output_aliases(
            &mut saved_data,
            &plan.option_aliases,
        );
        saved_data.retain(|name, _| plan.column_visibility.is_visible(name));
        let row_display_columns = public_row_display_columns(plan);
        let saved_display_values = display_values(&saved_data, &row_display_columns);
        let saved = GetTableDataResponse {
            data: saved_data,
            row_display_values: saved_display_values,
            row_display_columns: row_display_columns.clone(),
            resolved_links: HashMap::new(),
            version_review_token: String::new(),
            module_records: Vec::new(),
            navigation: None,
            value_overrides: Vec::new(),
            lookups_suspended: !row.try_get_raw("__suspended").map_err(plan_row_error)?.is_null(),
        };
        loaded.insert(
            (id, saved_version),
            BatchedLinkRow {
                saved,
                ledger_columns: plan.ledger_columns.clone(),
                formula_inputs: formula_inputs.clone(),
                current_revision,
                current_deleted,
                current_retired,
                saved_link_versions: read_link_versions(&row, plan)?,
            },
        );
    }
    Ok(loaded)
}

fn read_link_versions(
    row: &sqlx::postgres::PgRow,
    plan: &TableReadPlan,
) -> Result<HashMap<String, LinkRead>, Status> {
    let held = row.try_get::<Option<serde_json::Value>, _>("__suspended")
        .map_err(plan_row_error)?;
    let positions = row.try_get::<Option<serde_json::Value>, _>("__positions")
        .map_err(plan_row_error)?;
    let mut versions = HashMap::new();
    for link in &plan.link_columns {
        let version = row.try_get::<Option<i64>, _>(link.alias.as_str()).map_err(plan_row_error)?;
        if let Some(version) = version {
            let key = link.version_column.as_str();
            let held_position = held.as_ref().and_then(|values| values.get(key));
            let position = held_position
                .or_else(|| {
                    if link.mode == LinkMode::Copied {
                        positions.as_ref()?.get(key)
                    } else {
                        None
                    }
                })
                .filter(|value| held_position.is_some() || value["revision"].as_i64() == Some(version));
            let label = position.and_then(|value| value.get("label"))
                .map(|parts| serde_json::from_value(parts.clone())).transpose().map_err(crate::error::internal)?;
            let position = position.cloned().map(serde_json::from_value)
                .transpose().map_err(crate::error::data_loss)?.map(std::sync::Arc::new);
            versions.insert(link.display_name.clone(), LinkRead { label, held: held_position.is_some(), position });
        }
    }
    Ok(versions)
}

fn decode_batched_row(
    row: &sqlx::postgres::PgRow,
    plan: &TableReadPlan,
    selected_public_columns: &[String],
    instants: InstantText<'_>,
) -> Result<HashMap<String, String>, Status> {
    let mut data = HashMap::new();
    for (index, column_name) in selected_public_columns.iter().enumerate() {
        let alias = format!("__field_{index}");
        let mapping = plan
            .column_mappings
            .iter()
            .find(|mapping| mapping.display_name == *column_name);
        let currency = row_money_currency(row, mapping)?;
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
    expose_source_currencies(row, &plan.column_mappings, &mut data, "")?;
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
    profile_name: &str,
    plan: &TableReadPlan,
    record_id: i64,
    user_timezone: &str,
) -> Result<LoadedRowPayload, Status> {
    let qualifier = "current_source.";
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
    let held = suspension_sql(plan.resolved.schema_id, plan.resolved.table_definition_id, "current_source.id");
    let positions = crate::catalog::shared::link_paths::resolved_positions_sql(
        plan.resolved.table_definition_id, "current_source.id", true,
    );
    select_columns.push(format!("public.read_link_positions({held} -> '$link_positions') AS __suspended"));
    select_columns.push(format!("{positions} AS __positions"));
    let sql = format!(
        "SELECT {} FROM {} current_source WHERE id = $1 AND NOT deleted",
        select_columns.join(", "), plan.qualified_table,
    );
    let row_result = sqlx::query(sqlx::AssertSqlSafe(sql)).bind(record_id).fetch_one(db_pool).await;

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
    let mut reads = read_link_versions(&row, plan)?;
    let baselines = row.try_get::<Option<serde_json::Value>, _>(
        "__positions",
    ).map_err(plan_row_error)?;
    for link in &plan.link_columns {
        if let Some(mut read) = reads.remove(&link.display_name) {
            let id = data
                .get(&link.display_name)
                .and_then(|value| value.parse::<i64>().ok())
                .ok_or_else(|| {
                    crate::error::internal(format!(
                        "Stored link '{}' does not contain a valid row id",
                        link.display_name
                    ))
                })?;
            if read.position.as_ref().is_some_and(|pin| pin.id != id || pin.table != link.target.table_definition_id) {
                read.position = None;
                read.label = None;
            }
            let accepted = if link.mode == LinkMode::Copied {
                read.position.clone()
            } else {
                baselines.as_ref().and_then(|all| all.get(&link.version_column))
                    .cloned().map(serde_json::from_value::<LinkPosition>).transpose().map_err(crate::error::data_loss)?
                    .map(std::sync::Arc::new)
                    .filter(|pin| pin.table == link.target.table_definition_id && pin.id == id)
            };
            links.push(StoredLink {
                accepted,
                display_name: link.display_name.clone(),
                target: link.target.clone(),
                id,
                mode: if !read.held { link.mode } else { LinkMode::Copied },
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

    let mut value_overrides = {
        let mut connection = db_pool.acquire().await.map_err(crate::error::internal)?;
        super::value_overrides::warnings(&mut connection, plan.resolved.table_definition_id, record_id)
            .await?
    };
    value_overrides.retain(|warning| plan.column_visibility.is_visible(&warning.column));

    Ok(LoadedRowPayload {
        response: GetTableDataResponse {
            data,
            row_display_values,
            row_display_columns,
            resolved_links: HashMap::new(),
            version_review_token: String::new(),
            module_records: Vec::new(),
            navigation: None,
            value_overrides,
            lookups_suspended: !row.try_get_raw("__suspended").map_err(plan_row_error)?.is_null(),
        },
        links,
    })
}

pub(crate) fn unavailable_link(id: i64) -> ResolvedTableLink {
    ResolvedTableLink {
        id,
        effective: None,
        status: ResolvedTableLinkStatus::Unavailable as i32,
        available_update: None,
        accepted: None,
    }
}

fn restricted_link_values(response: GetTableDataResponse) -> ResolvedLinkValues {
    let row_display_columns = response.row_display_columns;
    let display_columns = row_display_columns.iter().cloned().collect::<HashSet<_>>();
    let data = response
        .data
        .into_iter()
        .filter(|(column, _)| display_columns.contains(column))
        .collect();
    ResolvedLinkValues {
        source_revision: 0,
        data,
        row_display_values: response.row_display_values,
        row_display_columns,
        links: HashMap::new(),
        live: false,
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
    use super::{quote_identifier, restricted_link_values, unavailable_link};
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
            version_review_token: String::new(),
            module_records: Vec::new(),
            navigation: None,
            value_overrides: Vec::new(),
            lookups_suspended: false,
        };

        let restricted = restricted_link_values(response);

        assert_eq!(restricted.source_revision, 0);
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
        assert!(link.effective.is_none());
        assert!(link.available_update.is_none());
    }

    #[test]
    fn display_aliases_are_quoted_as_sql_identifiers() {
        assert_eq!(
            quote_identifier(r#"Total"; DROP TABLE rows; --"#),
            r#""Total""; DROP TABLE rows; --""#
        );
    }
}
