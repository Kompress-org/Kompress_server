use super::{denied, internal, permission::PermissionContext, projections};
use common::field_type::FieldType;
use sqlx::{PgPool, Row};
use tonic::Status;
use ui_guide::{catalog::Requirement, protocol as g, types::*};

struct Column {
    name: String,
    kind: FieldType,
    required: bool,
    hidden: bool,
}
async fn columns(pool: &PgPool, id: i64) -> Result<Vec<Column>, Status> {
    let declarations: serde_json::Value =
        sqlx::query_scalar("SELECT columns FROM table_definitions WHERE id = $1")
            .bind(id)
            .fetch_one(pool)
            .await
            .map_err(internal)?;
    let declarations: Vec<crate::table_definition::models::ColumnDeclaration> =
        serde_json::from_value(declarations).map_err(internal)?;
    let rows = sqlx::query_as::<_, (String, String, bool)>(
        "SELECT display_name, field_type, hidden_from_forms
         FROM table_definition_columns WHERE table_definition_id = $1 ORDER BY ordinal",
    )
    .bind(id)
    .fetch_all(pool)
    .await
    .map_err(internal)?;
    rows.into_iter()
        .map(|(name, kind, hidden)| {
            // Declarations are keyed by display name. A generated column has none.
            let required = declarations
                .iter()
                .find(|d| d.name == name)
                .is_some_and(|d| d.required);
            Ok(Column {
                name,
                kind: FieldType::parse(&kind).map_err(internal)?,
                required,
                hidden,
            })
        })
        .collect()
}
pub(super) async fn field(
    pool: &PgPool,
    ctx: &PermissionContext,
    table: &UserText,
    column: &UserText,
) -> Result<Option<g::FieldExplanation>, Status> {
    let Some(table) = ctx.table(table) else {
        return Ok(None);
    };
    let visibility = crate::capabilities::registry()
        .load_column_visibility(pool, table.id, &table.name)
        .await
        .map_err(internal)?;
    for c in columns(pool, table.id).await? {
        if UserText::new(&c.name) != *column || !visibility.is_visible(&c.name) {
            continue;
        }
        let meaning = match &c.kind {
            FieldType::Link(_) => FieldMeaning::Link,
            FieldType::Accounting(_) => FieldMeaning::Accounting,
            FieldType::BankReconciliation(_)
            | FieldType::Eshop(_)
            | FieldType::ExchangeRates(_)
            | FieldType::Inventory(_)
            | FieldType::PostingTemplates(_)
            | FieldType::Pricing(_)
            | FieldType::Sales(_) => FieldMeaning::ModuleDefined,
            _ => FieldMeaning::UserDefined,
        };
        return Ok(Some(g::FieldExplanation {
            field_type: projections::field_type(&c.kind)?,
            required: c.required,
            format_hint: projections::format_hint(&c.kind),
            meaning,
        }));
    }
    let system = match column.as_str() {
        "id" | "row_revision" => Some((FieldType::BigInt, FieldMeaning::SystemIdentifier)),
        "created_at" => Some((
            FieldType::Instant(common::field_type::FieldPrecision::ZERO),
            FieldMeaning::CreatedAt,
        )),
        "deleted" => Some((FieldType::Boolean, FieldMeaning::ModuleDefined)),
        _ => None,
    };
    system
        .map(|(kind, meaning)| {
            Ok(g::FieldExplanation {
                field_type: projections::field_type(&kind)?,
                required: false,
                format_hint: projections::format_hint(&kind),
                meaning,
            })
        })
        .transpose()
}
pub(super) async fn schema(
    pool: &PgPool,
    ctx: &PermissionContext,
    table: &UserText,
) -> Result<g::Schema, Status> {
    let mut output = g::Schema {
        columns: Vec::new(),
        links: Vec::new(),
        indexes: Vec::new(),
        script_target_columns: Vec::new(),
    };
    if !ctx.permits(&Requirement::Area(StructArea::Table)) {
        return Err(denied());
    }
    let Some(table) = ctx.table(table) else {
        return Ok(output);
    };
    for c in columns(pool, table.id).await? {
        output.columns.push(g::SchemaColumn {
            name: UserText::new(&c.name),
            field_type: projections::field_type(&c.kind)?,
            required: c.required,
            hidden: c.hidden,
        });
    }
    let links = sqlx::query_as::<_, (String, i64, String)>(
        "SELECT source.display_name, target.id, target.table_name
         FROM table_definition_links link
         JOIN table_definition_columns source ON source.id = link.column_id
         JOIN table_definitions target ON target.id = link.linked_table_id AND NOT target.deleted
         WHERE link.source_table_id = $1",
    )
    .bind(table.id)
    .fetch_all(pool)
    .await
    .map_err(internal)?;
    for (column, target_id, target_table) in links {
        if ctx.tables.iter().any(|t| t.id == target_id) {
            output.links.push(g::SchemaLink {
                column: UserText::new(&column),
                target_table: UserText::new(&target_table),
            });
        }
    }
    let indexes: serde_json::Value =
        sqlx::query_scalar("SELECT indexes FROM table_definitions WHERE id = $1")
            .bind(table.id)
            .fetch_one(pool)
            .await
            .map_err(internal)?;
    let indexes: Vec<String> = serde_json::from_value(indexes).map_err(internal)?;
    let names = sqlx::query_as::<_, (String, String)>("SELECT physical_name, display_name FROM table_definition_columns WHERE table_definition_id = $1")
        .bind(table.id).fetch_all(pool).await.map_err(internal)?;
    for index in indexes {
        if let Some((_, alias)) = names.iter().find(|(physical, _)| physical == &index) {
            output.indexes.push(g::SchemaIndex {
                columns: vec![UserText::new(alias)],
            });
        }
    }
    let targets = sqlx::query_scalar::<_, String>(
        "SELECT column_meta.display_name FROM table_scripts script
         JOIN table_definition_columns column_meta ON column_meta.table_definition_id = script.table_definitions_id
           AND column_meta.physical_name = script.target_column
         WHERE script.table_definitions_id = $1 ORDER BY column_meta.ordinal",
    ).bind(table.id).fetch_all(pool).await.map_err(internal)?;
    output.script_target_columns = targets.iter().map(|v| UserText::new(v)).collect();
    Ok(output)
}
pub(super) async fn validation(
    pool: &PgPool,
    ctx: &PermissionContext,
    table: &UserText,
    column: Option<&UserText>,
) -> Result<g::Validation, Status> {
    let mut output = g::Validation { rules: Vec::new() };
    if !ctx.permits(&Requirement::Area(StructArea::Validation)) {
        return Err(denied());
    }
    let Some(table) = ctx.table(table) else {
        return Ok(output);
    };
    let rows = sqlx::query(
        "SELECT column_meta.display_name, validation.config, validation.locked
         FROM table_validation_rules validation
         JOIN table_definition_columns column_meta ON column_meta.table_definition_id = validation.table_def_id
           AND column_meta.physical_name = validation.data_key
         WHERE validation.table_def_id = $1 ORDER BY column_meta.ordinal",
    ).bind(table.id).fetch_all(pool).await.map_err(internal)?;
    for row in rows {
        let name: String = row.try_get("display_name").map_err(internal)?;
        if column.is_some_and(|c| *c != UserText::new(&name)) {
            continue;
        }
        let config = row.try_get("config").map_err(internal)?;
        let locked = row.try_get("locked").map_err(internal)?;
        let value =
            crate::table_validation::config::deserialize_field_validation(name.clone(), config)
                .map_err(internal)?;
        output
            .rules
            .extend(projections::validation(&name, &value, locked));
    }
    Ok(output)
}
