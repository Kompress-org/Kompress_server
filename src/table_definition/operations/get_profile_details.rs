// src/table_definition/operations/get_profile_details.rs
use crate::script_support::naming::ScriptNaming;
use crate::table_definition::managed_table::ManagedTableKind;
use common::carry::CarryRules;
use common::proto::kompress::table_definition::{
    ColumnBehavior, GetProfileDetailsRequest, GetProfileDetailsResponse,
    LinkMode, LinkedValueDefinition, ScriptInfo, TableDetail,
};
use sqlx::PgPool;
use std::collections::HashMap;
use tonic::{Request, Response, Status};

use crate::catalog::shared::features::CatalogFeatures;
use crate::catalog::shared::table_resolution::GLOBAL_SCHEMA_NAME;
use crate::table_definition::models::column_semantics;
use crate::table_definition::operations::post_table_definition::validate_profile_scope;

struct TableRecord {
    id: i64,
    row_revision: i64,
    owner_link: Option<String>,
    table_name: String,
    columns: serde_json::Value,
    indexes: serde_json::Value,
    unique_groups: serde_json::Value,
    row_display_columns: Vec<String>,
    table_kind: ManagedTableKind,
    schema_id: i64,
    is_global: bool,
    owner_profile: String,
    storage: Option<serde_json::Value>,
    /// Whether naming this table by its owner and name finds this very table,
    /// so its rows can be counted without resolving it again.
    names_itself: bool,
}

struct ScriptRecord {
    id: i64,
    table_definitions_id: i64,
    target_column: String,
    target_column_type: String,
    script: String,
    description: Option<String>,
    display_equation: Option<String>,
}

pub async fn get_profile_details(
    db_pool: &PgPool,
    request: Request<GetProfileDetailsRequest>,
) -> Result<Response<GetProfileDetailsResponse>, Status> {
    let user_id = crate::auth::rbac::claims(&request)?.sub;
    let role = crate::auth::rbac::role_of(db_pool, &request).await?;
    let sees_every_table = crate::auth::rbac::enforce(
        &role,
        crate::auth::rbac::area::TABLE,
        crate::auth::rbac::MANAGE,
    )
    .map_err(|e| crate::error::internal(e.to_string()))?;
    let request = request.into_inner();
    let profile_name = validate_profile_scope(&request.profile_name)?;

    let schema = crate::catalog::repo::profiles::id_by_name(db_pool, &profile_name)
        .await
        .map_err(|e| crate::error::internal(format!("Failed to fetch profile: {}", e)))?;

    let schema_id = schema.ok_or_else(|| {
        crate::i18n::status_args(
            tonic::Code::NotFound,
            "server-template-e927b7623722",
            &[("v0", format!("{}", profile_name))],
        )
    })?;

    let table_records = sqlx::query_as!(
        TableRecord,
        r#"
        SELECT definition.id, definition.row_revision, definition.table_name, definition.columns,
               definition.indexes, definition.unique_groups, definition.row_display_columns,
               definition.lifecycle_policy->>'owner_link_column' AS "owner_link?",
               definition.table_kind AS "table_kind: ManagedTableKind",
               definition.schema_id, definition.is_global,
               owner_schema.name AS owner_profile,
               binding.storage AS "storage?",
               definition.id IS NOT DISTINCT FROM (
                   SELECT candidate.id
                   FROM table_definitions candidate
                   JOIN schemas candidate_schema ON candidate_schema.id = candidate.schema_id
                   WHERE candidate.deleted = FALSE
                     AND candidate.canonical_table_name = definition.canonical_table_name
                     AND (candidate_schema.name = owner_schema.name OR candidate.is_global = TRUE)
                   ORDER BY candidate.is_global ASC
                   LIMIT 1
               ) AS "names_itself!"
        FROM table_definitions definition
        JOIN schemas owner_schema ON owner_schema.id = definition.schema_id
        LEFT JOIN table_storage_bindings binding ON binding.table_definition_id = definition.id
        WHERE definition.deleted = FALSE
          AND (definition.schema_id = $1
               OR ($2::text <> $3::text AND definition.is_global = TRUE))
        ORDER BY definition.table_name
        "#,
        schema_id,
        &profile_name,
        GLOBAL_SCHEMA_NAME,
    )
    .fetch_all(db_pool)
    .await
    .map_err(|e| crate::error::internal(format!("Failed to fetch tables: {}", e)))?;

    // Same rule as the profile tree: a data role sees what it may read or bulk
    // transfer, and nothing else.
    let visible_ids = if sees_every_table {
        None
    } else {
        let table_ids = table_records.iter().map(|record| record.id).collect::<Vec<_>>();
        Some(crate::auth::rbac::visible_table_definitions(db_pool, &role, &table_ids).await?)
    };
    let visible_records = table_records
        .into_iter()
        .filter(|record| visible_ids.as_ref().is_none_or(|ids| ids.contains(&record.id)))
        .collect::<Vec<_>>();
    // Asking for one named profile and being able to read nothing in it is a
    // permission problem, and is reported as one. Silently returning an empty
    // profile would leave the caller guessing whether the tables are missing or
    // merely out of reach.
    if !sees_every_table && visible_records.is_empty() {
        return Err(crate::i18n::status_args(
            tonic::Code::PermissionDenied,
            "server-template-e4c997cc7556",
            &[
                ("v0", format!("{}", role)),
                ("v1", format!("{}", profile_name)),
            ],
        ));
    }

    let table_records = visible_records;
    let visible_table_ids = table_records
        .iter()
        .map(|record| record.id)
        .collect::<Vec<_>>();
    let mut carry_rules_by_table = crate::table_definition::carry_rules::load(
        db_pool,
        &visible_table_ids,
        Some(&visible_table_ids),
    )
    .await?;
    let mut my_carry_rules_by_table = crate::table_definition::carry_rules::load_mine(
        db_pool,
        user_id,
        &visible_table_ids,
        Some(&visible_table_ids),
    )
    .await?;
    let mut ui_helper_by_table =
        crate::table_definition::ui_helper::load_table_ui_helpers_public(
            db_pool,
            &visible_table_ids,
        )
        .await?;
    // A table its own name finds is counted from the metadata already loaded,
    // all in one query; any other is resolved by name as before.
    let mut own_sources = Vec::with_capacity(table_records.len());
    let mut has_data_by_table = HashMap::with_capacity(table_records.len());
    for record in &table_records {
        if record.names_itself {
            own_sources.push((
                record.id,
                crate::catalog::shared::table_source::from_metadata(
                    record.schema_id,
                    record.owner_profile.clone(),
                    record.table_name.clone(),
                    record.storage.clone(),
                )?,
            ));
            continue;
        }
        let has_data = crate::catalog::shared::table_data_state::table_has_rows(
            db_pool,
            &record.owner_profile,
            &record.table_name,
        )
        .await?;
        has_data_by_table.insert(record.id, has_data);
    }
    has_data_by_table.extend(
        crate::catalog::shared::table_data_state::sources_have_rows(db_pool, &own_sources)
            .await?,
    );

    let script_records = sqlx::query_as!(
        ScriptRecord,
        r#"
        SELECT ts.id, ts.table_definitions_id,
               target_column.display_name AS target_column,
               ts.target_column_type, ts.script, ts.description, ts.display_equation
        FROM table_scripts ts
        JOIN table_definitions td ON ts.table_definitions_id = td.id AND td.deleted = FALSE
        JOIN table_definition_columns target_column
          ON target_column.table_definition_id = ts.table_definitions_id
         AND target_column.physical_name = ts.target_column
        WHERE td.id = ANY($1::bigint[])
        ORDER BY ts.table_definitions_id, target_column.display_name
        "#,
        visible_table_ids.as_slice(),
    )
    .fetch_all(db_pool)
    .await
    .map_err(|e| crate::error::internal(format!("Failed to fetch scripts: {}", e)))?;

    // Scripts are kept in real column names, which mean nothing outside the
    // server, so each is put back into the aliases its columns carry now.
    let mut naming_tx = db_pool
        .begin()
        .await
        .map_err(|e| crate::error::internal(format!("Failed to read column names: {}", e)))?;
    let mut scripts_by_table: HashMap<i64, Vec<ScriptInfo>> = HashMap::new();
    let mut naming_by_table: HashMap<i64, ScriptNaming> = HashMap::new();
    for rec in script_records {
        let owner_schema_id = table_records
            .iter()
            .find(|record| record.id == rec.table_definitions_id)
            .map(|record| record.schema_id)
            .ok_or_else(|| crate::error::internal("Script owner table is missing"))?;
        if !naming_by_table.contains_key(&rec.table_definitions_id) {
            let naming =
                ScriptNaming::load(&mut naming_tx, owner_schema_id, rec.table_definitions_id)
                    .await?;
            naming_by_table.insert(rec.table_definitions_id, naming);
        }
        let naming = &naming_by_table[&rec.table_definitions_id];
        let script_info = ScriptInfo {
            script_id: rec.id,
            target_column: rec.target_column,
            target_column_type: rec.target_column_type.to_string(),
            script: naming.to_alias(&rec.script)?,
            description: rec.description.unwrap_or_default(),
            display_equation: rec.display_equation.unwrap_or_default(),
        };
        scripts_by_table
            .entry(rec.table_definitions_id)
            .or_default()
            .push(script_info);
    }
    naming_tx
        .rollback()
        .await
        .map_err(|e| crate::error::internal(format!("Failed to read column names: {}", e)))?;

    let projection_rows = sqlx::query!(
        r#"SELECT output.table_definition_id, output.display_name,
                  link_column.display_name AS link_name,
                  source_column.display_name AS source_name, projection.mode, projection.overridable
           FROM table_definition_link_projections projection
           JOIN table_definition_columns output ON output.id = projection.output_column_id
           JOIN table_definition_columns link_column ON link_column.id = projection.link_column_id
           JOIN table_definition_columns source_column ON source_column.id = projection.source_column_id
           WHERE output.table_definition_id = ANY($1)"#,
        visible_table_ids.as_slice(),
    )
    .fetch_all(db_pool)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load projection behavior: {error}")))?;
    let mut projections_by_table = HashMap::<i64, Vec<(String, String, String, LinkMode, bool)>>::new();
    for projection in projection_rows {
        let mode = crate::table_definition::models::parse_link_mode(projection.mode)?;
        projections_by_table
            .entry(projection.table_definition_id)
            .or_default()
            .push((projection.display_name, projection.link_name, projection.source_name, mode, projection.overridable));
    }

    let module_column_metadata = crate::capabilities::registry()
        .column_metadata_for_tables(db_pool, &visible_table_ids)
        .await?;
    // Which column was generated from which, as recorded when they were
    // created -- the only thing that still knows, now that a companion need not
    // be named after its parent.
    let generated_from_by_table =
        crate::catalog::shared::column_mapping::load_generated_from_by_table(
            db_pool,
            &visible_table_ids,
        )
        .await
        .map_err(|error| {
            crate::error::internal(format!(
                "Failed to load generated column provenance: {error}"
            ))
        })?;
    let column_id_rows = sqlx::query!(
        r#"SELECT table_definition_id, id, ordinal, physical_name, display_name, field_type,
                  hidden_from_forms
           FROM table_definition_columns
           WHERE table_definition_id = ANY($1) AND child_link_column_id IS NULL"#,
        visible_table_ids.as_slice(),
    )
    .fetch_all(db_pool)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load column identities: {error}")))?;
    let mut column_behaviors_by_table = HashMap::<i64, HashMap<String, (i64, bool)>>::new();
    let mut column_ordinals = HashMap::<(i64, String), i32>::new();
    let mut column_public_names = HashMap::new();
    let selected_modules = crate::capabilities::for_profile(db_pool, &profile_name).await?;
    let mut column_visibility_by_table =
        HashMap::<i64, crate::capabilities::ColumnVisibility>::new();
    let table_names_by_id = table_records
        .iter()
        .map(|table| (table.id, table.table_name.as_str()))
        .collect::<HashMap<_, _>>();
    for row in column_id_rows {
        let table_id = row.table_definition_id;
        let column_id = row.id;
        let display_name = row.display_name;
        let hidden_from_forms = row.hidden_from_forms;
        column_ordinals.insert((table_id, display_name.clone()), row.ordinal);
        let physical_name = row.physical_name;
        let field_type = crate::table_definition::models::decode_field_type(&row.field_type, "field_type")
            .map_err(|error| crate::error::internal(format!("Invalid column type: {error}")))?;
        let table_name = table_names_by_id
            .get(&table_id)
            .ok_or_else(|| crate::error::internal("Column owner table is missing"))?;
        if !selected_modules.column_visible(&crate::capabilities::ColumnPresentationContext {
            table_name,
            physical_name: &physical_name,
            public_name: &display_name,
            logical_type: Some(&field_type),
        })? {
            column_visibility_by_table
                .entry(table_id)
                .or_default()
                .hide(&display_name);
        }
        column_public_names.insert((table_id, physical_name), display_name.clone());
        column_behaviors_by_table
            .entry(table_id)
            .or_default()
            .insert(display_name, (column_id, hidden_from_forms));
    }
    let option_vocabulary_rows = sqlx::query!(
        r#"SELECT column_definition.id AS column_id, column_definition.field_type,
                  column_definition.physical_name, validation.config AS "config?"
           FROM table_definition_columns column_definition
           LEFT JOIN table_validation_rules validation
             ON validation.table_def_id = column_definition.table_definition_id
            AND validation.data_key = column_definition.physical_name
           WHERE column_definition.table_definition_id = ANY($1)
             AND column_definition.child_link_column_id IS NULL"#,
        visible_table_ids.as_slice(),
    )
    .fetch_all(db_pool)
    .await
    .map_err(|error| {
        crate::error::internal(format!("Failed to load option vocabularies: {error}"))
    })?;
    let mut option_values_by_column = HashMap::<i64, Vec<String>>::new();
    for row in option_vocabulary_rows {
        let field_type = crate::table_definition::models::decode_field_type(&row.field_type, "field_type")
            .map_err(|error| {
                crate::error::internal(format!("Invalid option field type: {error}"))
            })?;
        if let Some(vocabulary) = crate::catalog::shared::option_aliases::option_vocabulary(
            &field_type,
            &row.physical_name,
            row.config,
        )? {
            option_values_by_column.insert(row.column_id, vocabulary.values);
        }
    }
    let option_alias_rows = sqlx::query!(
        r#"SELECT alias.column_id, alias.canonical_value, alias.display_alias
           FROM column_option_value_aliases alias
           JOIN table_definition_columns column_definition ON column_definition.id = alias.column_id
           WHERE column_definition.table_definition_id = ANY($1::bigint[])
           ORDER BY alias.column_id, alias.canonical_value"#,
        visible_table_ids.as_slice(),
    )
    .fetch_all(db_pool)
    .await
    .map_err(|error| crate::error::internal(format!("Failed to load option aliases: {error}")))?;
    let mut option_alias_overrides_by_column = HashMap::<i64, HashMap<String, String>>::new();
    for row in option_alias_rows {
        option_alias_overrides_by_column
            .entry(row.column_id)
            .or_default()
            .insert(row.canonical_value, row.display_alias);
    }
    let reserved = selected_modules.reserved_postings(&mut *db_pool.acquire().await.map_err(crate::error::internal)?, schema_id).await?;
    let writers = sqlx::query_as::<_, (i64, String, bool)>(
        "SELECT source.id, target.field_type, EXISTS(
            SELECT 1 FROM table_scripts s WHERE s.table_definitions_id = source.table_definition_id
              AND s.target_column = source.physical_name AND s.enforcement = $2)
         FROM table_definition_ledger_postings posting
         JOIN table_definition_columns source ON source.id = posting.source_column_id
         JOIN table_definition_columns target ON target.id = posting.target_column_id
         WHERE posting.date_column_id IS NOT NULL AND source.table_definition_id = ANY($1)
           AND target.table_definition_id = ANY($1)",
    ).bind(&visible_table_ids).bind(common::blueprint::ScriptEnforcement::Overridable.as_db())
        .fetch_all(db_pool).await.map_err(crate::error::internal)?;
    // Only the labels for states already public on the target cross the visibility boundary.
    // A column that looks the state up shows the same labels.
    let labels = sqlx::query_as::<_, (i64, String, String, String)>(
        "WITH RECURSIVE shown (column_id, target_id) AS (
             SELECT id, id FROM table_definition_columns
             WHERE table_definition_id = ANY($1) AND id IN (SELECT target_column_id FROM table_definition_ledger_postings)
             UNION
             SELECT output.id, shown.target_id FROM shown
             JOIN table_definition_link_projections projection ON projection.source_column_id = shown.column_id
             JOIN table_definition_columns output ON output.id = projection.output_column_id
             WHERE output.table_definition_id = ANY($1)
         )
         SELECT shown.column_id, target.field_type, alias.canonical_value, alias.display_alias
         FROM table_definition_ledger_postings posting
         JOIN table_definition_columns target ON target.id = posting.target_column_id
         JOIN shown ON shown.target_id = target.id
         JOIN column_option_value_aliases alias ON alias.column_id = posting.source_column_id
         WHERE posting.date_column_id IS NOT NULL
           AND NOT EXISTS (SELECT 1 FROM table_definition_ledger_postings other
                           WHERE other.target_column_id = target.id AND other.source_column_id <> posting.source_column_id)",
    ).bind(&visible_table_ids).fetch_all(db_pool).await.map_err(crate::error::internal)?;
    let mut enum_labels = HashMap::<_, HashMap<_, _>>::new();
    for (column, field, state, label) in labels {
        let field = crate::table_definition::models::decode_field_type(&field, "field_type")
            .map_err(crate::error::internal)?;
        if field.enum_ledger_options().is_some_and(|options| options.position(&state).is_some()) {
            enum_labels.entry(column).or_default().insert(state, label);
        }
    }
    let mut posting_options = HashMap::<_, Vec<_>>::new();
    let mut overridable_writers = std::collections::HashSet::new();
    for (writer, target, overridable) in writers {
        let target = crate::table_definition::models::decode_field_type(&target, "field_type")
            .map_err(crate::error::internal)?;
        let Some(options) = target.enum_ledger_options() else { continue };
        if overridable {
            overridable_writers.insert(writer);
        }
        for state in options.as_slice() {
            if option_values_by_column.get(&writer).is_some_and(|allowed| !allowed.contains(state)) {
                continue;
            }
            let value = option_alias_overrides_by_column.get(&writer)
                .and_then(|aliases| aliases.get(state)).unwrap_or(state);
            posting_options.entry(writer).or_default().push(
                common::proto::kompress::table_definition::PostingOption {
                    state: state.clone(),
                    value: value.clone(),
                    reserved: reserved.contains(&(writer, state.clone())),
                },
            );
        }
    }
    // A visible writer can have its own list even when the ledger is private.
    // Mark only values already in that list, without exposing the target's options.
    for (writer, state) in reserved {
        if !option_values_by_column.get(&writer).is_some_and(|values| values.contains(&state)) {
            continue;
        }
        let choices = posting_options.entry(writer).or_default();
        if choices.iter().any(|choice| choice.state == state) {
            continue;
        }
        let value = option_alias_overrides_by_column.get(&writer)
            .and_then(|aliases| aliases.get(&state)).unwrap_or(&state).clone();
        choices.push(common::proto::kompress::table_definition::PostingOption {
            state, value, reserved: true,
        });
    }
    let mut module_semantics_by_table =
        HashMap::<i64, HashMap<String, crate::table_definition::models::ColumnSemantics>>::new();
    for (identity, semantics) in module_column_metadata {
        if let Some(public_name) = column_public_names.get(&identity) {
            module_semantics_by_table
                .entry(identity.0)
                .or_default()
                .insert(public_name.clone(), semantics);
        }
    }

    let rate_companion_rows = sqlx::query!(
        r#"SELECT table_definition_id, display_name, generated_role AS "generated_role!"
         FROM table_definition_columns
         WHERE table_definition_id = ANY($1::bigint[])
           AND generated_role IN ('conversion', 'exchange_rate', 'exchange_rate_date')"#,
        visible_table_ids.as_slice(),
    )
    .fetch_all(db_pool)
    .await
    .map_err(crate::error::internal)?;
    let mut rate_companions_by_table = HashMap::<i64, Vec<(String, String)>>::new();
    for row in rate_companion_rows {
        rate_companions_by_table
            .entry(row.table_definition_id)
            .or_default()
            .push((row.display_name, row.generated_role));
    }

    let postings_by_column =
        crate::ledgers::posting::details(db_pool, &visible_table_ids).await?;

    let requirements_by_table = crate::table_script::derived::display_requirements(db_pool, &visible_table_ids).await?;

    // A child reference column is shown only beside a child the caller sees.
    let mut child_references_by_table =
        HashMap::<i64, Vec<crate::table_definition::child_references::ChildReferenceColumn>>::new();
    for reference in
        crate::table_definition::child_references::load_in_scope(db_pool, &visible_table_ids, schema_id)
            .await?
    {
        if visible_table_ids.contains(&reference.child_table_id) {
            child_references_by_table
                .entry(reference.parent_table_id)
                .or_default()
                .push(reference);
        }
    }

    let mut conditions = HashMap::<_, Vec<_>>::new();
    for row in sqlx::query!(
        "SELECT link.table_definition_id, link.display_name, linked.table_definition_id AS target,
                linked.display_name AS linked_column, own.display_name AS own_column
         FROM table_definition_link_conditions c
         JOIN table_definition_columns link ON link.id = c.link_column_id
         JOIN table_definition_columns linked ON linked.id = c.linked_column_id
         JOIN table_definition_columns own ON own.id = c.own_column_id
         WHERE link.table_definition_id = ANY($1) AND linked.table_definition_id = ANY($1)
         ORDER BY linked.display_name", visible_table_ids.as_slice(),
    ).fetch_all(db_pool).await.map_err(crate::error::internal)? {
        let visible = |table, name: &str| column_visibility_by_table.get(&table)
            .is_none_or(|visibility| visibility.is_visible(name));
        if visible(row.target, &row.linked_column) && visible(row.table_definition_id, &row.own_column) {
            conditions.entry((row.table_definition_id, row.display_name)).or_default()
                .push(common::proto::kompress::table_definition::LinkCondition {
                    linked_column: row.linked_column,
                    own_column: row.own_column,
                });
        }
    }

    let tables = table_records
        .into_iter()
        .map(|rec| -> Result<TableDetail, Status> {
            let table_name = rec.table_name;
            let mut columns: Vec<crate::table_definition::models::ColumnDeclaration> =
                serde_json::from_value(rec.columns).map_err(|e| {
                    crate::error::internal(format!(
                        "Failed to parse columns for table '{}': {}",
                        table_name, e
                    ))
                })?;
            for column in &mut columns {
                column.link_conditions = conditions.remove(&(rec.id, column.name.clone())).unwrap_or_default();
                column.ledger_postings = postings_by_column
                    .get(&(rec.id, column.name.clone()))
                    .cloned()
                    .unwrap_or_default();
            }
            let generated_from = generated_from_by_table.get(&rec.id);
            let stored_behaviors = column_behaviors_by_table.get(&rec.id);
            let mut column_semantics_by_name = columns
                .iter()
                .map(|column| {
                    let semantics = column_semantics(
                        &column.field_type,
                        generated_from
                            .and_then(|parents| parents.get(&column.name))
                            .map(String::as_str),
                    );
                    (column.name.clone(), semantics)
                })
                .collect::<HashMap<_, _>>();
            let companions = rate_companions_by_table.remove(&rec.id).unwrap_or_default();
            let companion = |role: &str| companions.iter().find(|(_, kind)| kind == role).map(|(name, _)| name);
            use crate::table_definition::models::companion_role;
            if let (Some(rate), Some(date), Some(parents)) = (
                companion(companion_role::EXCHANGE_RATE), companion(companion_role::EXCHANGE_RATE_DATE), generated_from,
            ) && let Some(column) = columns.iter_mut().find(|column| &column.name == rate) {
                column.exchange_rate = Some(common::proto::kompress::table_definition::ExchangeRateDefinition {
                    currency_column: parents.get(rate).cloned().ok_or_else(crate::column_types::exchange_rate::invalid_definition)?,
                    basis_date_column: parents.get(date).cloned().ok_or_else(crate::column_types::exchange_rate::invalid_definition)?,
                });
            }
            for (name, role) in companions {
                if let Some(semantics) = column_semantics_by_name.get_mut(&name) {
                    semantics.generated = true;
                    semantics.read_only = role == companion_role::CONVERSION;
                }
            }
            for (column_name, metadata) in module_semantics_by_table
                .remove(&rec.id)
                .unwrap_or_default()
            {
                if let Some(semantics) = column_semantics_by_name.get_mut(&column_name) {
                    *semantics = metadata;
                }
            }
            for (output, link, source, mode, overridable) in projections_by_table.remove(&rec.id).unwrap_or_default() {
                if let Some(column) = columns.iter_mut().find(|column| column.name == output) {
                    column.linked_value = Some(LinkedValueDefinition {
                        link_column: link.clone(),
                        source_column: source.clone(),
                        mode: mode as i32,
                        overridable,
                    });
                }
                if let Some(semantics) = column_semantics_by_name.get_mut(&output) {
                    semantics.generated = false;
                    semantics.read_only = !overridable;
                    if semantics.generated_from.is_empty() {
                        semantics.generated_from = format!("{link}.{source}");
                    }
                    semantics.renameable = true;
                }
            }
            // A user-maintained system table is filled in by the profile itself, so its
            // columns stay writable even though its structure is backend-owned.
            let storage =
                rec.storage
                    .map(
                        serde_json::from_value::<
                            crate::catalog::module_tables::table_spec::StorageSpec,
                        >,
                    )
                    .transpose()
                    .map_err(crate::error::internal)?;
            let features = CatalogFeatures::new(rec.table_kind, &table_name, storage.as_ref());
            if !features
                .supports(common::proto::kompress::table_definition::CatalogFeature::WriteRows)
            {
                for semantics in column_semantics_by_name.values_mut() {
                    semantics.read_only = true;
                }
            }

            let mut column_behaviors = column_semantics_by_name
                .into_iter()
                .map(|(column_name, semantics)| {
                    let (column_id, hidden_from_forms) = stored_behaviors
                        .and_then(|behaviors| behaviors.get(&column_name))
                        .copied()
                        .filter(|(column_id, _)| *column_id > 0)
                        .ok_or_else(|| {
                            crate::error::internal(format!(
                                "Column identity for '{}.{}' is missing",
                                table_name, column_name
                            ))
                        })?;
                    Ok((
                        column_name.clone(),
                        ColumnBehavior {
                            required_by: requirements_by_table.get(&rec.id).and_then(|requirements| requirements.get(&column_name)).cloned().unwrap_or_default(),
                            generated: semantics.generated,
                            read_only: semantics.read_only,
                            generated_from: semantics.generated_from,
                            renameable: semantics.renameable,
                            column_id,
                            hidden_from_forms,
                            company_source_options: if columns.iter().any(|column|
                                column.name == column_name && column.field_type == common::field_type::FieldType::CompanySource)
                            {
                                crate::modules::company_directory::source_options(
                                    option_alias_overrides_by_column.get(&column_id),
                                )
                            } else {
                                Vec::new()
                            },
                            overridable_script: overridable_writers.contains(&column_id),
                            posting_options: posting_options.remove(&column_id).unwrap_or_default(),
                            enum_labels: enum_labels.remove(&column_id).unwrap_or_default(),
                            option_value_aliases: option_values_by_column
                                .remove(&column_id)
                                .map(|values| {
                                    crate::catalog::shared::option_aliases::public_aliases(
                                        &values,
                                        &option_alias_overrides_by_column
                                            .remove(&column_id)
                                            .unwrap_or_default(),
                                    )
                                })
                                .unwrap_or_default(),
                        },
                    ))
                })
                .collect::<Result<HashMap<_, _>, Status>>()?;

            let mut scripts = scripts_by_table.remove(&rec.id).unwrap_or_default();
            let mut indexes: Vec<String> =
                serde_json::from_value(rec.indexes).map_err(|error| {
                    crate::error::internal(format!("Failed to parse table indexes: {error}"))
                })?;

            let visibility = column_visibility_by_table
                .remove(&rec.id)
                .unwrap_or_default();
            columns.retain(|column| visibility.is_visible(&column.name));
            column_behaviors.retain(|name, _| visibility.is_visible(name));
            scripts.retain(|script| visibility.is_visible(&script.target_column));
            let mut unique_groups: Vec<common::proto::kompress::table_definition::UniqueGroup> =
                serde_json::from_value(rec.unique_groups).map_err(crate::error::internal)?;
            unique_groups.retain(|group| group.columns.iter().all(|name| visibility.is_visible(name)));
            indexes.retain(|name| visibility.is_visible(name));
            let row_display_columns = rec
                .row_display_columns
                .into_iter()
                .filter(|name| visibility.is_visible(name))
                .collect();
            // The table's own columns and its child reference columns, in the
            // order the table presents them.
            let mut ordered_columns = columns
                .iter()
                .map(|column| {
                    let ordinal = column_ordinals
                        .get(&(rec.id, column.name.clone()))
                        .copied()
                        .unwrap_or(i32::MAX);
                    ((false, ordinal), column.to_request())
                })
                .collect::<Vec<_>>();
            for reference in child_references_by_table.remove(&rec.id).unwrap_or_default() {
                let semantics = column_semantics(&common::field_type::FieldType::ChildReference, None);
                column_behaviors.insert(
                    reference.display_name.clone(),
                    ColumnBehavior {
                        generated: semantics.generated,
                        read_only: semantics.read_only,
                        generated_from: semantics.generated_from,
                        renameable: semantics.renameable,
                        column_id: reference.column_id,
                        hidden_from_forms: reference.hidden_from_forms,
                        ..Default::default()
                    },
                );
                let mut definition = crate::table_definition::models::ColumnDeclaration::new(
                    reference.display_name.clone(),
                    common::field_type::FieldType::ChildReference,
                )
                .to_request();
                definition.child_reference = Some(reference.definition(&profile_name));
                ordered_columns.push((reference.order_key(), definition));
            }
            ordered_columns.sort_by_key(|(key, _)| *key);
            Ok(TableDetail {
                name: table_name,
                id: rec.id,
                row_version: rec.row_revision,
                owner_link_column: rec.owner_link
                    .and_then(|physical| column_public_names.get(&(rec.id, physical)).cloned())
                    .filter(|alias| visibility.is_visible(alias)),
                columns: ordered_columns.into_iter().map(|(_, column)| column).collect(),
                scripts,
                row_display_columns,
                column_behaviors,
                table_kind: common::proto::kompress::table_definition::ManagedTableKind::from(
                    rec.table_kind,
                )
                .into(),
                global: rec.is_global,
                catalog_features: features.public_features(),
                profile_name: rec.owner_profile,
                has_data: has_data_by_table.get(&rec.id).copied().unwrap_or(false),
                indexes,
                unique_groups,
                carry_rules: Some((&CarryRules {
                    defaults: carry_rules_by_table.remove(&rec.id).unwrap_or_default(),
                    mine: my_carry_rules_by_table.remove(&rec.id),
                }).into()),
                ui_helper: ui_helper_by_table
                    .remove(&rec.id)
                    .filter(|config| !config.is_default())
                    .map(|config| config.to_proto()),
            })
        })
        .collect::<Result<Vec<_>, _>>()?;

    Ok(Response::new(GetProfileDetailsResponse {
        profile_name,
        tables,
    }))
}
