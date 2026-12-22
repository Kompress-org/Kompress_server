//! An ordinary column that starts taking its value through a link. It stays
//! the same column, so designs, mappings and modules bound to it keep working,
//! and the values its rows already have stay as manual ones.

use super::{ResolvedProjection, register_projection};
use crate::catalog::shared::table_resolution::ResolvedTable;
use common::alias::canonical_alias;
use common::blueprint::ColumnDeclaration;
use common::field_type::FieldType;
use common::money::MoneyRounding;
use common::proto::kompress::table_definition::{CatalogFeature, LinkMode};
use sqlx::{Postgres, Transaction};
use tonic::Status;

pub(super) struct ExistingColumn {
    id: i64,
    physical_name: String,
    field_type: FieldType,
    currency: Option<String>,
    rounding: MoneyRounding,
    declaration: ColumnDeclaration,
}

impl ExistingColumn {
    pub(super) fn name(&self) -> &str {
        &self.declaration.name
    }

    /// Whether only the choices a linked value can also have are set.
    fn is_plain(&self) -> bool {
        self.declaration
            == ColumnDeclaration {
                required: self.declaration.required,
                rounding: self.declaration.rounding,
                currency: self.declaration.currency.clone(),
                ..ColumnDeclaration::new(self.name(), self.field_type.clone())
            }
    }
}

/// The table's own column of this name. A linked value, a generated column or
/// a child reference is none, so adding it again fails as any taken name does.
pub(super) async fn find(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    name: &str,
) -> Result<Option<ExistingColumn>, Status> {
    let Some(recipe) = crate::table_definition::recipe::load(tx, table_id).await? else {
        return Ok(None);
    };
    let Some(mut declaration) = recipe.columns.into_iter().find(|column| {
        column.linked_value.is_none() && canonical_alias(&column.name) == canonical_alias(name)
    }) else {
        return Ok(None);
    };
    let (id, physical_name, display_name, field_type, currency, rounding):
        (i64, String, String, String, Option<String>, String) = sqlx::query_as(
        "SELECT id, physical_name, display_name, field_type, currency, rounding FROM table_definition_columns
         WHERE table_definition_id = $1 AND canonical_display_name = $2 AND child_link_column_id IS NULL",
    )
    .bind(table_id)
    .bind(canonical_alias(name))
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    declaration.name = display_name;
    Ok(Some(ExistingColumn {
        id,
        physical_name,
        field_type: FieldType::parse(&field_type).map_err(crate::error::internal)?,
        currency,
        rounding: rounding.parse().map_err(crate::error::internal)?,
        declaration,
    }))
}

pub(super) async fn adopt(
    tx: &mut Transaction<'_, Postgres>,
    table: &ResolvedTable,
    columns: Vec<(ExistingColumn, ResolvedProjection)>,
) -> Result<(), Status> {
    if columns.is_empty() {
        return Ok(());
    }
    let id = table.table_definition_id;
    crate::catalog::shared::features::require(&mut **tx, id, CatalogFeature::AddColumns).await?;
    let indexes: serde_json::Value =
        sqlx::query_scalar("SELECT indexes FROM table_definitions WHERE id = $1 AND deleted = FALSE FOR UPDATE")
            .bind(id)
            .fetch_one(&mut **tx)
            .await
            .map_err(crate::error::internal)?;
    let indexes: Vec<String> = serde_json::from_value(indexes).map_err(crate::error::internal)?;
    let source = crate::catalog::shared::table_source::load(&mut **tx, id).await?;
    // No row may be written between marking the values typed so far and the
    // column starting to follow its link.
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "LOCK TABLE {} IN SHARE ROW EXCLUSIVE MODE",
        source.physical_relation()
    )))
    .execute(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    let links_changed = columns.iter().any(|(column, _)| column.field_type.link_target().is_some());
    for (column, mut projection) in columns {
        require_adoptable(tx, table, &column, &projection, &indexes).await?;
        projection.definition.name = column.name().to_owned();
        projection.column.name = column.name().to_owned();
        let physical = crate::catalog::shared::table_source::quote(&column.physical_name);
        if projection.definition.overridable {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "INSERT INTO table_row_value_overrides (table_definition_id, row_id, target_column)
                 SELECT $1, id, $2 FROM {} WHERE {} AND {physical} IS NOT NULL",
                source.physical_relation(), source.scope_predicate(),
            )))
            .bind(id)
            .bind(&column.physical_name)
            .execute(&mut **tx)
            .await
            .map_err(crate::error::internal)?;
        } else {
            // LOOKUP is virtual. Keep the catalogue id used by bindings, but
            // only replace empty storage, including any soft-deleted rows.
            crate::catalog::shared::features::require(&mut **tx, id, CatalogFeature::ReplaceDefinition).await?;
            let relation = source.physical_relation();
            if source.storage.is_some() || sqlx::query_scalar::<_, bool>(sqlx::AssertSqlSafe(format!(
                "SELECT EXISTS (SELECT 1 FROM {relation})"
            )))
            .fetch_one(&mut **tx)
            .await
            .map_err(crate::error::internal)? {
                return Err(mode_error(table, &column, &projection, "storage"));
            }
            sqlx::query(sqlx::AssertSqlSafe(format!("ALTER TABLE {relation} DROP COLUMN {physical}")))
                .execute(&mut **tx)
                .await
                .map_err(crate::error::internal)?;
        }
        register_projection(tx, id, &projection).await?;
        let linked = projection.column.linked_value.as_ref()
            .ok_or_else(|| crate::error::internal("A linked value has no source"))?;
        crate::table_definition::recipe::record_adopted(tx, id, column.name(), linked).await?;
    }
    // Assigning any column moves the revision an editor of the table compares.
    sqlx::query("UPDATE table_definitions SET columns = columns WHERE id = $1")
        .bind(id)
        .execute(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
    crate::search::enqueue_table_search_reindex(tx, &table.schema_name, &table.table_name)
        .await
        .map_err(crate::error::internal)?;
    crate::capabilities::registry()
        .definition(
            tx,
            crate::capabilities::DefinitionPhase::AfterChange,
            crate::capabilities::DefinitionContext {
                schema_id: table.schema_id,
                profile_name: &table.schema_name,
                table_definition_id: Some(id),
                table_name: &table.table_name,
                global: table.is_global,
                profile_is_new: false,
                links_changed,
            },
            &[],
            None,
        )
        .await
}

fn mode_error(
    table: &ResolvedTable,
    column: &ExistingColumn,
    projection: &ResolvedProjection,
    reason: &str,
) -> Status {
    crate::i18n::status_args(
        tonic::Code::FailedPrecondition,
        "server-linked-value-existing-mode",
        &[
            ("table", table.table_name.clone()),
            ("column", column.name().to_owned()),
            ("link", projection.definition.link_column.clone()),
            ("reason", reason.into()),
        ],
    )
}

async fn require_adoptable(
    tx: &mut Transaction<'_, Postgres>,
    table: &ResolvedTable,
    column: &ExistingColumn,
    projection: &ResolvedProjection,
    indexes: &[String],
) -> Result<(), Status> {
    let table_id = table.table_definition_id;
    let refused = |key, actual: String, expected: String| {
        Err(crate::i18n::status_args(
            tonic::Code::FailedPrecondition,
            key,
            &[
                ("table", table.table_name.clone()),
                ("column", column.name().to_owned()),
                ("actual", actual),
                ("expected", expected),
                ("source", projection.definition.source_column.clone()),
            ],
        ))
    };
    if !projection.definition.overridable
        && (projection.definition.mode != LinkMode::Lookup
            || !matches!(column.field_type, FieldType::Text | FieldType::Date | FieldType::Numeric | FieldType::Money)
            || projection.column.row_currency.is_some())
    {
        let reason = if projection.definition.mode == LinkMode::Lookup { "type" } else { "override" };
        return Err(mode_error(table, column, projection, reason));
    }
    if projection.column.field_type != column.field_type {
        return refused("server-linked-value-existing-type", column.field_type.to_string(), projection.column.field_type.to_string());
    }
    let setting = |reason: &str| refused("server-linked-value-existing-settings", reason.into(), String::new());
    if column.declaration.unique {
        return setting("unique");
    }
    if !column.is_plain() {
        return setting("definition");
    }
    let currency = column.currency.as_deref().unwrap_or_default();
    if currency != projection.column.currency {
        return refused("server-linked-value-existing-currency", currency.into(), projection.column.currency.clone());
    }
    let rounding = MoneyRounding::try_from(projection.column.rounding).map_err(crate::error::internal)?;
    if column.rounding != rounding {
        return refused("server-linked-value-existing-rounding",
            column.rounding.as_storage_str().into(), rounding.as_storage_str().into());
    }
    // A linked value has no module role. Ordinary document bindings stay
    // valid, but a role supplied by a module cannot become a projection.
    let documents: bool = sqlx::query_scalar("SELECT to_regclass('public.doc_bindings') IS NOT NULL")
        .fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    if documents && let Some(role) = sqlx::query_scalar::<_, crate::capabilities::contracts::ModuleColumnRole>(
        "SELECT binding.module_role FROM doc_bindings binding
         JOIN active_templates template ON template.schema_id = binding.schema_id
             AND template.applied_template_version_id = binding.template_version_id
         WHERE binding.column_definition_id = $1 AND binding.module_role IS NOT NULL LIMIT 1",
    )
    .bind(column.id).fetch_optional(&mut **tx).await.map_err(crate::error::internal)? {
        return refused("server-linked-value-existing-role", role.into(), String::new());
    }
    let scripted: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM table_scripts WHERE table_definitions_id = $1 AND target_column = $2)",
    )
    .bind(table_id)
    .bind(&column.physical_name)
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    let indexed = indexes.iter().any(|name| canonical_alias(name) == canonical_alias(column.name()));
    if scripted {
        return setting("script");
    }
    if indexed {
        return setting("index");
    }
    if crate::capabilities::registry().outputs(tx, table_id).await?.columns.contains(&column.physical_name) {
        return setting("vat");
    }
    if projection.definition.mode == LinkMode::Lookup {
        let ids = [column.id];
        crate::column_types::conversion::guard_column_removal(tx, &ids).await?;
        crate::column_types::row_currency::guard_column_removal(tx, &ids).await?;
        crate::ledgers::posting::guard_column_removal(tx, &ids).await?;
        super::reject_direct_ledger_input(&mut **tx, projection.source_column_id).await?;
        let modules = crate::capabilities::for_table_on(&mut **tx, table_id).await?;
        if modules.contains("accounting")
            && crate::modules::accounting::column_restrictions::load(&mut **tx, table_id).await?
                .iter().any(|(id, policy)| *id == column.id && policy.remove_error.is_some())
        {
            return setting("accounting");
        }
        if documents && sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (SELECT 1 FROM doc_bindings WHERE source_column_definition_id = $1)",
        )
        .bind(column.id)
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)? {
            return setting("document");
        }
        let (dependent, lookup): (bool, bool) = sqlx::query_as(
            "SELECT EXISTS (SELECT 1 FROM script_dependencies WHERE target_table_id = $1 AND context_info->>'column' = $2)
                 OR EXISTS (SELECT 1 FROM table_definition_link_projections WHERE source_column_id = $3 OR output_column_id = $4),
                    EXISTS (
                     SELECT 1 FROM table_definition_columns c JOIN table_definition_links l ON l.column_id = c.id
                     WHERE c.table_definition_id = $1 AND c.canonical_display_name = $5 AND l.mode = $6
                       AND NOT EXISTS (SELECT 1 FROM table_definition_link_projections WHERE output_column_id = c.id)
                 )",
        )
        .bind(table_id).bind(&column.physical_name).bind(column.id).bind(projection.source_column_id)
        .bind(canonical_alias(&projection.definition.link_column)).bind(LinkMode::Lookup as i16)
        .fetch_one(&mut **tx)
        .await
        .map_err(crate::error::internal)?;
        if !lookup {
            return Err(mode_error(table, column, projection, "link"));
        }
        if dependent {
            return setting("dependency");
        }
    }
    Ok(())
}
