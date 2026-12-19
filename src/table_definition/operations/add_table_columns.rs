use common::field_type::FieldType;
use crate::catalog::shared::object_naming::{
    column_index_name, column_unique_index_name, foreign_key_index_name, foreign_key_name,
};
use crate::column_types::money::normalize_currency_code;
use crate::db::DatabaseContext;
use crate::ledgers::numeric::provision_quantity_ledger_system_table;
use crate::table_definition::managed_table::{ManagedTableKind, link_version_column_name};
use crate::table_definition::models::{
    ColumnDeclaration, TableDefinitionRequest, GeneratedAliases, expand_generated_columns, field_type_sql,
    validate_ledger_configuration, validate_unique_configuration,
};
use crate::table_definition::operations::post_table_definition::TableIdentifierKind;
use crate::table_definition::operations::post_table_definition::{
    is_reserved_schema, validate_column_alias, validate_profile_scope, validate_table_identifier,
};
use crate::table_validation::config::{default_field_validation, serialize_field_validation};
use common::row_currency::RowCurrency;
use common::alias::{canonical_alias, canonical_table_name};
use common::proto::kompress::table_definition::{
    AddTableColumnsRequest, MoneyRounding, TableDefinitionResponse,
};
use sqlx::{Postgres, Transaction};
use std::collections::HashSet;
use tonic::Status;

struct ExistingTableDefinition {
    id: i64,
    columns: serde_json::Value,
    indexes: serde_json::Value,
    table_kind: ManagedTableKind,
}

struct PreparedColumn {
    virtual_value: bool,
    display_name: String,
    field_type: FieldType,
    link_mode: common::proto::kompress::table_definition::LinkMode,
    sql_type: String,
    rounding: MoneyRounding,
    currency: Option<String>,
    row_currency: RowCurrency,
    quantity_ledger: bool,
    boolean_ledger: i32,
    required: bool,
    unique: bool,
    /// Display name of the column this was generated from, and what it is to
    /// that column. Resolved to a physical column when the rows are written.
    generated_from: Option<String>,
    generated_role: Option<&'static str>,
}

struct SqlColumnAddition {
    virtual_value: bool,
    ordinal: i32,
    physical_name: String,
    display_name: String,
    field_type: FieldType,
    link_mode: common::proto::kompress::table_definition::LinkMode,
    sql_type: String,
    rounding: MoneyRounding,
    currency: Option<String>,
    row_currency: RowCurrency,
    quantity_ledger: bool,
    boolean_ledger: i32,
    generated_from: Option<String>,
    generated_role: Option<&'static str>,
    required: bool,
    unique: bool,
}

pub(crate) enum ChildReferenceCreation {
    Immediate,
    /// The caller synchronizes child references in the same transaction.
    Deferred,
}

pub(crate) struct PreparedAddColumns {
    pub(super) recipe_columns: Vec<common::proto::kompress::table_definition::ColumnDefinition>,
    pub(super) child_reference_creation: ChildReferenceCreation,
    pub(super) nonnegative_ledger_columns: Vec<String>,
    recipe_aliases: Vec<common::proto::kompress::table_definition::GeneratedColumnAlias>,
    profile_name: String,
    table_name: String,
    columns: Vec<PreparedColumn>,
    required_modules: Vec<&'static str>,
    indexes: Vec<String>,
    conversions: Vec<crate::column_types::conversion::DeclaredConversion>,
    ledger_postings: Vec<crate::ledgers::posting::DeclaredPosting>,
}

pub async fn add_table_columns(
    db_pool: &DatabaseContext,
    request: AddTableColumnsRequest,
) -> Result<TableDefinitionResponse, Status> {
    if request
        .columns
        .iter()
        .any(super::link_column_projection::has_linked_value)
    {
        return super::link_column_projection::add_table_columns(db_pool, request).await;
    }
    let prepared = prepare_add_columns(request)?;

    save_added_columns(db_pool, prepared).await
}

async fn save_added_columns(
    db_pool: &DatabaseContext,
    prepared: PreparedAddColumns,
) -> Result<TableDefinitionResponse, Status> {
    let schema_change = crate::catalog::shared::read_plan_cache::begin_schema_change(db_pool).await;
    let mut tx = db_pool
        .begin()
        .await
        .map_err(|e| crate::error::internal(format!("Failed to start transaction: {}", e)))?;

    match execute_add_columns(&mut tx, prepared).await {
        Ok(response) => {
            schema_change.commit(tx).await.map_err(|e| {
                crate::error::internal(format!("Failed to commit transaction: {}", e))
            })?;
            Ok(response)
        }
        Err(e) => {
            let _ = tx.rollback().await;
            Err(e)
        }
    }
}

pub(crate) fn prepare_add_columns(
    request: AddTableColumnsRequest,
) -> Result<PreparedAddColumns, Status> {
    let nonnegative_ledger_columns = request.nonnegative_ledger_columns;
    let request = TableDefinitionRequest {
        columns: request.columns.into_iter().map(ColumnDeclaration::from_request)
            .collect::<Result<_, _>>()?,
        profile_name: request.profile_name,
        table_name: request.table_name,
        indexes: request.indexes,
        generated_aliases: request.generated_aliases,
        ..Default::default()
    };
    let mut prepared = prepare_typed_add_columns(request)?;
    prepared.nonnegative_ledger_columns = nonnegative_ledger_columns;
    Ok(prepared)
}

/// Names each addition's currency relationship physically. A currency column or
/// a source link may be one this request adds or one the table already has.
async fn resolve_row_currencies(
    tx: &mut Transaction<'_, Postgres>,
    table_id: i64,
    additions: &mut [SqlColumnAddition],
    existing: &[crate::catalog::shared::column_mapping::TableColumnMapping],
    new_links: &[(String, i64, String)],
) -> Result<(), Status> {
    let physical_by_alias = additions
        .iter()
        .map(|column| (column.display_name.clone(), column.physical_name.clone()))
        .chain(
            existing
                .iter()
                .map(|column| (column.display_name.clone(), column.physical_name.clone())),
        )
        .map(|(display, physical)| (canonical_alias(&display), physical))
        .collect::<std::collections::HashMap<_, _>>();
    let physical = |name: &str| {
        physical_by_alias
            .get(&canonical_alias(name))
            .cloned()
            .ok_or_else(|| {
                crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-row-currency-source",
                    &[("v0", name.to_string())],
                )
            })
    };
    for column in additions.iter_mut() {
        column.row_currency.resolve_columns(physical)?;
        let Some(source) = column.row_currency.source_mut() else {
            continue;
        };
        let linked_table = match new_links
            .iter()
            .find(|(link, _, _)| *link == source.link_column)
        {
            Some((_, table, _)) => *table,
            None => crate::column_types::row_currency::linked_table_of(
                &mut **tx,
                table_id,
                &source.link_column,
            )
            .await?,
        };
        source.source_column = crate::column_types::row_currency::resolve_source_column(
            &mut **tx,
            linked_table,
            &source.source_column,
        )
        .await?;
    }
    Ok(())
}

pub(crate) fn prepare_typed_add_columns(
    request: TableDefinitionRequest,
) -> Result<PreparedAddColumns, Status> {
    let profile_name = validate_profile_scope(&request.profile_name)?;
    if is_reserved_schema(&profile_name) {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-d00d91ff597c",
        ));
    }

    let table_name =
        validate_table_identifier(&request.table_name, TableIdentifierKind::UserTable)?;
    if request.columns.is_empty() {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-7d58b611f867",
        ));
    }
    let recipe_columns = request.columns.iter().map(ColumnDeclaration::to_request).collect();
    let recipe_aliases = request.generated_aliases.clone();
    let columns = request.columns;
    crate::capabilities::registry().validate_column_additions(&columns)?;
    let required_modules = crate::capabilities::registry().definition_modules(
        &TableDefinitionRequest {
            columns: columns.clone(),
            ..Default::default()
        },
    );
    for column in &columns {
        validate_ledger_configuration(column)?;
        validate_unique_configuration(column)?;
    }

    let requested_column_names = columns
        .iter()
        .map(|column| column.name.clone())
        .collect::<HashSet<_>>();
    // ACCOUNTING is refused above, so the generated columns an append can
    // produce are the PHONE and IBAN companions -- which carry their own
    // provenance, and so may be named by the request like any other column.
    let aliases = GeneratedAliases::new(&request.generated_aliases)?;
    let conversions = crate::column_types::conversion::declared(&columns, false)?;
    let ledger_postings = crate::ledgers::posting::declared(&columns, false)?;
    let virtual_names = columns.iter().filter(|column| column.linked_value.as_ref().is_some_and(|linked| !linked.overridable))
        .map(|column| column.name.clone()).collect::<HashSet<_>>();
    let requested_columns = expand_generated_columns(columns, &aliases)?;
    let mut seen_columns = HashSet::new();
    let mut columns = Vec::with_capacity(requested_columns.len());
    for expanded in requested_columns {
        let generated_from = expanded.generated_from.clone();
        let generated_role = expanded.generated_role;
        let column = expanded.definition;
        let display_name = validate_column_alias(&column.name)?;
        if !seen_columns.insert(canonical_alias(&display_name)) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-0e4fc6ecaeaf",
                &[("v0", format!("{}", display_name))],
            ));
        }

        let field_type = column.field_type.clone();
        let is_money = field_type.is_money();
        let rounding = MoneyRounding::try_from(column.rounding).map_err(|_| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-67bde3d7060c")
        })?;
        if !is_money && rounding != MoneyRounding::None {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-c455f6709a45",
                &[("v0", format!("{}", display_name))],
            ));
        }
        let row_currency = crate::column_types::row_currency::from_declaration(&field_type, column.row_currency.as_ref())?;
        let currency = if is_money {
            if column.currency.is_empty() {
                None
            } else {
                Some(normalize_currency_code(&column.currency)?)
            }
        } else {
            if !column.currency.is_empty() {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-87b9f417f08f",
                    &[("v0", format!("{}", display_name))],
                ));
            }
            None
        };
        columns.push(PreparedColumn {
            virtual_value: virtual_names.contains(&display_name)
                || generated_from.as_ref().is_some_and(|parent| virtual_names.contains(parent)),
            display_name,
            field_type,
            link_mode: column.link_mode,
            sql_type: field_type_sql(&column.field_type)
                .ok_or_else(|| crate::error::internal("Compound column has no storage type"))?,
            rounding,
            currency,
            row_currency,
            quantity_ledger: column.quantity_ledger,
            boolean_ledger: column.boolean_ledger,
            required: column.required,
            unique: column.unique,
            generated_from,
            generated_role,
        });
    }

    let mut seen_indexes = HashSet::new();
    let mut indexes = Vec::with_capacity(request.indexes.len());
    for index in request.indexes {
        let index = validate_column_alias(&index)?;
        if !seen_indexes.insert(index.clone()) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-c051a5e1c9b5",
                &[("v0", format!("{}", index))],
            ));
        }
        if !requested_column_names.contains(index.as_str()) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-de64ba0281bc",
                &[("v0", format!("{}", index))],
            ));
        }
        if columns.iter().any(|column| column.unique && column.display_name == index) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-unique-already-indexed",
                &[("v0", index)],
            ));
        }

        indexes.push(index);
    }

    Ok(PreparedAddColumns {
        recipe_columns,
        child_reference_creation: ChildReferenceCreation::Immediate,
        nonnegative_ledger_columns: Vec::new(),
        recipe_aliases,
        profile_name,
        table_name,
        columns,
        required_modules,
        indexes,
        conversions,
        ledger_postings,
    })
}

pub(crate) async fn add_generated_column(
    tx: &mut Transaction<'_, Postgres>,
    profile_name: &str,
    table_name: &str,
    column: crate::table_definition::models::ExpandedColumn,
) -> Result<TableDefinitionResponse, Status> {
    let generated_from = column.generated_from;
    let generated_role = column.generated_role;
    let mut prepared = prepare_typed_add_columns(TableDefinitionRequest {
        profile_name: profile_name.to_owned(),
        table_name: table_name.to_owned(),
        columns: vec![column.definition],
        ..Default::default()
    })?;
    prepared.recipe_columns.clear();
    prepared.recipe_aliases.clear();
    prepared.columns[0].generated_from = generated_from;
    prepared.columns[0].generated_role = generated_role;
    execute_add_columns(tx, prepared).await
}

pub(crate) async fn execute_add_columns(
    tx: &mut Transaction<'_, Postgres>,
    mut prepared: PreparedAddColumns,
) -> Result<TableDefinitionResponse, Status> {
    let resolved = crate::catalog::shared::table_resolution::resolve_visible_table(
        &mut **tx,
        &prepared.profile_name,
        &prepared.table_name,
    )
    .await?;
    let physical_schema = resolved.schema_name.clone();
    let stored_table_name = resolved.table_name.clone();
    if resolved.is_global
        && prepared
            .columns
            .iter()
            .any(|column| {
                column.quantity_ledger
                    || column.boolean_ledger != 0
                    || column.field_type.enum_ledger_options().is_some()
            })
    {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-dea7d479fa5c",
        ));
    }
    if prepared.columns.iter().any(|column| column.quantity_ledger) {
        provision_quantity_ledger_system_table(tx, resolved.schema_id, &resolved.schema_name)
            .await?;
    }

    let table_def = sqlx::query_as!(
        ExistingTableDefinition,
        r#"
        SELECT definition.id, definition.columns, definition.indexes,
               definition.table_kind AS "table_kind: ManagedTableKind"
        FROM table_definitions definition
        WHERE definition.id = $1 AND definition.deleted = FALSE
        FOR UPDATE
        "#,
        resolved.table_definition_id,
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(|e| crate::error::internal(format!("Table lookup failed: {}", e)))?
    .ok_or_else(|| crate::i18n::status(tonic::Code::NotFound, "server-b654319287ec"))?;

    let default_currency = sqlx::query_scalar!(
        "SELECT COALESCE(definition.default_currency, profile.accounting_currency)
         FROM table_definitions definition JOIN schemas profile ON profile.id = definition.schema_id
         WHERE definition.id = $1 AND definition.deleted = FALSE",
        table_def.id,
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    // A currency column the table already has is shared, not added again.
    let existing_mappings =
        crate::catalog::shared::column_mapping::load_table_column_mappings(&mut **tx, table_def.id, &[])
            .await
            .map_err(crate::error::internal)?;
    // A standalone batch expands each new group's controls. Reuse an existing
    // selector by identity even when its generated columns have been renamed.
    if prepared.conversions.iter().any(|column| !column.rate_group.is_empty()) {
        use crate::table_definition::models::companion_role;
        let existing = crate::column_types::conversion::load(&mut **tx, table_def.id, &existing_mappings).await?;
        let mut shared = HashSet::new();
        for column in &prepared.conversions {
            let group = &column.rate_group;
            if group.is_empty() || !existing.iter().any(|other| other.rate_group == *group) { continue; }
            // Blueprint creation may add posting columns in a later batch,
            // replaying the selector aliases already applied to the group.
            if matches!(prepared.child_reference_creation, ChildReferenceCreation::Immediate) && prepared.recipe_aliases.iter().any(|alias| {
                ["rate mode", "rate date", "rate"].into_iter().any(|suffix| alias.generated_name.trim() == format!("{group} {suffix}"))
            }) {
                return Err(crate::i18n::status_args(tonic::Code::InvalidArgument,
                    "server-conversion-group", &[("v0", group.clone())]));
            }
            shared.insert(column.amount_column.as_str());
        }
        prepared.columns.retain(|column| {
            !(column.generated_from.as_deref().is_some_and(|parent| shared.contains(parent))
                && matches!(column.generated_role, Some(companion_role::RATE_MODE | companion_role::RATE_DATE | companion_role::RATE)))
        });
    }
    for column in &mut prepared.columns {
        if column.field_type.is_money() && !column.row_currency.is_row_money() {
            column.currency = Some(super::post_table_definition::resolve_money_currency(
                column.currency.as_deref(),
                default_currency.as_deref(),
                &column.display_name,
            )?);
        }
    }
    let source = crate::catalog::shared::table_source::load(&mut **tx, table_def.id).await?;
    crate::catalog::shared::features::CatalogFeatures::new(
        table_def.table_kind,
        &source.relation,
        source.storage.as_ref(),
    )
    .require(common::proto::kompress::table_definition::CatalogFeature::AddColumns)?;
    let mut stored_columns: Vec<ColumnDeclaration> =
        serde_json::from_value(table_def.columns.clone())
            .map_err(|e| crate::error::internal(format!("Failed to parse table columns: {}", e)))?;
    let mut stored_indexes: Vec<String> = serde_json::from_value(table_def.indexes.clone())
        .map_err(|e| crate::error::internal(format!("Failed to parse table indexes: {}", e)))?;

    // A child reference column is named too, in some profile's view if not in
    // this one's, and a column of the table is seen in every view.
    let mut existing_columns = stored_columns
        .iter()
        .map(|column| canonical_alias(&column.name))
        .collect::<HashSet<_>>();
    existing_columns.extend(
        crate::table_definition::child_references::canonical_names_on_table(&mut **tx, table_def.id)
            .await?,
    );
    for column in &prepared.columns {
        let shares_currency = matches!(column.row_currency, RowCurrency::Currency { .. })
            && prepared.columns.iter().any(|amount| {
                amount.row_currency.stored_currency_column().is_some_and(|currency| {
                    canonical_alias(currency) == canonical_alias(&column.display_name)
                })
            })
            && existing_mappings.iter().any(|mapping| {
                mapping.field_type == common::field_type::FieldType::Currency
                    && canonical_alias(&mapping.display_name) == canonical_alias(&column.display_name)
            });
        if existing_columns.contains(&canonical_alias(&column.display_name)) && !shares_currency {
            return Err(crate::i18n::status_args(
                tonic::Code::AlreadyExists,
                "server-template-24c7de2a7783",
                &[
                    ("v0", format!("{}", column.display_name)),
                    ("v1", format!("{}", prepared.table_name)),
                ],
            ));
        }
    }

    let maxima = sqlx::query!(
        r#"SELECT COALESCE(MAX(ordinal), 0)::INTEGER AS "max_ordinal!",
                  COALESCE(MAX(
                    CASE WHEN physical_name ~ '^[0-9]+$' THEN physical_name::BIGINT END
                  ), 0)::BIGINT AS "max_physical_number!"
           FROM table_definition_columns
           WHERE table_definition_id = $1 AND scope_schema_id IS NULL"#,
        table_def.id,
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(|e| crate::error::internal(format!("Failed to fetch column ordinal: {}", e)))?;
    let max_physical_number = maxima.max_physical_number;
    let max_ordinal = maxima.max_ordinal.max(stored_columns.len() as i32);

    let modules = crate::capabilities::for_table_on(&mut **tx, table_def.id).await?;
    modules.require_modules(&prepared.required_modules)?;
    modules.validate_field_types(
        prepared
            .columns
            .iter()
            .map(|column| &column.field_type),
    )?;

    let mut additions = prepared
        .columns
        .into_iter()
        .enumerate()
        .map(|(idx, column)| {
            let ordinal = max_ordinal + idx as i32 + 1;
            let physical_number = max_physical_number + idx as i64 + 1;
            SqlColumnAddition {
                virtual_value: column.virtual_value,
                ordinal,
                physical_name: physical_number.to_string(),
                display_name: column.display_name,
                field_type: column.field_type,
                link_mode: column.link_mode,
                sql_type: column.sql_type,
                rounding: column.rounding,
                currency: column.currency,
                row_currency: column.row_currency,
                quantity_ledger: column.quantity_ledger,
                boolean_ledger: column.boolean_ledger,
                required: column.required,
                unique: column.unique,
                generated_from: column.generated_from,
                generated_role: column.generated_role,
            }
        })
        .collect::<Vec<_>>();

    // Every link is settled before any DDL runs: a target that does not exist,
    // or one that may not be linked to, must fail as a bad request rather than
    // as a database error halfway through altering the table.
    let mut resolved_links = Vec::new();
    for column in &additions {
        let Some(linked_table) = column.field_type.link_target().map(str::to_owned) else {
            continue;
        };

        if prepared.indexes.contains(&column.display_name) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-d940677b096e",
                &[("v0", format!("{}", column.display_name))],
            ));
        }

        if canonical_table_name(&linked_table) == canonical_table_name(&stored_table_name) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-f59242d48af6",
                &[("v0", format!("{}", column.display_name))],
            ));
        }

        let linked = sqlx::query!(
            r#"SELECT definition.id, target_schema.name
               FROM table_definitions definition
               JOIN schemas target_schema ON target_schema.id = definition.schema_id
               WHERE definition.deleted = FALSE AND definition.canonical_table_name = $2
                 AND (definition.schema_id = $1 OR (definition.is_global = TRUE AND $3 = FALSE))
               ORDER BY definition.is_global ASC
               LIMIT 1"#,
            resolved.schema_id,
            canonical_table_name(&linked_table),
            resolved.is_global,
        )
        .fetch_optional(&mut **tx)
        .await
        .map_err(|e| crate::error::internal(format!("Linked table lookup failed: {}", e)))?
        .ok_or_else(|| {
            crate::i18n::status_args(
                tonic::Code::NotFound,
                "server-template-fae56fa54aed",
                &[("v0", format!("{}", linked_table))],
            )
        })?;

        resolved_links.push((column.physical_name.clone(), linked.id, linked.name));
    }
    resolve_row_currencies(
        tx,
        table_def.id,
        &mut additions,
        &existing_mappings,
        &resolved_links,
    )
    .await?;

    let mut sharing_refused = None;
    additions.retain(|column| {
        let RowCurrency::Currency { fill } = &column.row_currency else {
            return true;
        };
        let existing = existing_mappings.iter().find(|mapping| {
            mapping.field_type == common::field_type::FieldType::Currency
                && canonical_alias(&mapping.display_name) == canonical_alias(&column.display_name)
        });
        let Some(existing) = existing else {
            return true;
        };
        let same_fill = matches!(
            &existing.row_currency,
            RowCurrency::Currency { fill: existing }
                if existing == fill
        );
        if !same_fill {
            sharing_refused = Some(column.display_name.clone());
        }
        false
    });
    if let Some(name) = sharing_refused {
        return Err(crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-row-currency-shared",
            &[("v0", name)],
        ));
    }

    for column in &additions {
        stored_columns.push(ColumnDeclaration {
            name: column.display_name.clone(),
            field_type: column.field_type.clone(),
            link_mode: column.link_mode,
            rounding: column.rounding.into(),
            quantity_ledger: column.quantity_ledger,
            currency: column.currency.clone().unwrap_or_default(),
            required: column.required,
            unique: column.unique,
            boolean_ledger: column.boolean_ledger,
            linked_value: None,
            row_currency: None,
            conversion: None,
            ledger_postings: Vec::new(),
            accounting: None,
        });
    }
    stored_indexes.extend(prepared.indexes.iter().cloned());

    let columns_json = serde_json::to_value(&stored_columns)
        .map_err(|e| crate::error::internal(format!("Failed to serialize table columns: {}", e)))?;
    let indexes_json = serde_json::to_value(&stored_indexes)
        .map_err(|e| crate::error::internal(format!("Failed to serialize table indexes: {}", e)))?;

    // A module's shared table is not stored in the schema that owns its definition.
    let mut link_relations = std::collections::HashMap::new();
    for (column, linked_id, _) in &resolved_links {
        let target = crate::catalog::shared::table_source::load(&mut **tx, *linked_id).await?;
        link_relations.insert(column.clone(), target.physical_relation());
    }
    let alter_sql = generate_alter_table_sql(
        &physical_schema,
        &stored_table_name,
        &additions,
        &link_relations,
    );
    if additions.iter().any(|column| !column.virtual_value) {
        sqlx::query(sqlx::AssertSqlSafe(alter_sql.as_str()))
            .execute(&mut **tx)
            .await
            .map_err(|e| crate::error::internal(format!("Column addition failed: {}", e)))?;
    }

    sqlx::query!(
        r#"
        UPDATE table_definitions
        SET columns = $1, indexes = $2
        WHERE id = $3
        "#,
        columns_json,
        indexes_json,
        table_def.id,
    )
    .execute(&mut **tx)
    .await
    .map_err(|e| crate::error::internal(format!("Failed to update table definition: {}", e)))?;

    // A companion's parent is usually in the same request, so its physical name
    // is among the ones just assigned. Otherwise it is already on the table.
    let physical_by_display = additions
        .iter()
        .map(|column| (column.display_name.as_str(), column.physical_name.as_str()))
        .collect::<std::collections::HashMap<_, _>>();

    for column in &additions {
        let generated_from_physical_column = match &column.generated_from {
            Some(parent) => match physical_by_display.get(parent.as_str()) {
                Some(physical) => Some((*physical).to_string()),
                None => Some(
                    sqlx::query_scalar!(
                        "SELECT physical_name FROM table_definition_columns
                         WHERE table_definition_id = $1 AND display_name = $2
                           AND child_link_column_id IS NULL",
                        table_def.id,
                        parent,
                    )
                    .fetch_one(&mut **tx)
                    .await
                    .map_err(crate::error::internal)?,
                ),
            },
            None => None,
        };
        let row_currency = crate::column_types::row_currency::stored(&column.row_currency);
        sqlx::query!(
            r#"
            INSERT INTO table_definition_columns (
                table_definition_id, ordinal, physical_name, display_name, canonical_display_name, field_type,
                rounding, currency, generated_from_physical_column, generated_role,
                currency_column, currency_fill, currency_source_link, currency_source_column
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
            "#,
            table_def.id,
            column.ordinal,
            column.physical_name,
            column.display_name,
            canonical_alias(&column.display_name),
            column.field_type.to_string(),
            column.rounding.as_storage_str(),
            column.currency,
            generated_from_physical_column,
            column.generated_role,
            row_currency.currency_column,
            row_currency.fill,
            row_currency.source_link,
            row_currency.source_column,
        )
        .execute(&mut **tx)
        .await
        .map_err(|e| crate::error::internal(format!("Failed to save column mapping: {}", e)))?;

        if column.field_type == FieldType::CompanySource {
            for alias in crate::modules::company_directory::source_aliases() {
                sqlx::query!("INSERT INTO column_option_value_aliases (column_id, canonical_value, display_alias, canonical_display_alias) SELECT id, $3, $4, $5 FROM table_definition_columns WHERE table_definition_id = $1 AND physical_name = $2",
                    table_def.id, column.physical_name,
                    alias.canonical_value, alias.display_alias,
                    canonical_alias(&alias.display_alias))
                    .execute(&mut **tx).await.map_err(crate::error::internal)?;
            }
        }

        let validation = default_field_validation(
            column.physical_name.clone(),
            &column.field_type,
            column.required,
        );
        let default_cfg = serialize_field_validation(&validation)?;

        sqlx::query!(
            r#"
            INSERT INTO table_validation_rules (table_def_id, data_key, config)
            VALUES ($1, $2, $3)
            ON CONFLICT (table_def_id, data_key) DO NOTHING
            "#,
            table_def.id,
            column.physical_name,
            default_cfg,
        )
        .execute(&mut **tx)
        .await
        .map_err(|e| {
            crate::error::internal(format!(
                "Failed to insert default validation rule for column {}: {}",
                column.display_name, e
            ))
        })?;
    }

    // A link needs its metadata row and its index, the same two things
    // PostTableDefinition gives it.
    let mut link_index_sql = Vec::new();
    for (physical_name, linked_id, _) in &resolved_links {
        let column_id = sqlx::query_scalar!(
            r#"SELECT id FROM table_definition_columns
               WHERE table_definition_id = $1 AND physical_name = $2"#,
            table_def.id,
            physical_name,
        )
        .fetch_one(&mut **tx)
        .await
        .map_err(|e| crate::error::internal(format!("Added link column lookup failed: {}", e)))?;

        sqlx::query!(
            r#"INSERT INTO table_definition_links
               (column_id, source_table_id, linked_table_id, version_column_name, mode)
               VALUES ($1, $2, $3, $4, $5)"#,
            column_id,
            table_def.id,
            linked_id,
            link_version_column_name(physical_name),
            additions.iter().find(|column| column.physical_name == *physical_name)
                .ok_or_else(|| crate::error::internal("Added link has no column"))?.link_mode as i16,
        )
        .execute(&mut **tx)
        .await
        .map_err(|e| crate::error::internal(format!("Failed to save link: {}", e)))?;

        if matches!(prepared.child_reference_creation, ChildReferenceCreation::Immediate) {
            crate::table_definition::child_references::ensure_for_link(tx, column_id, None).await?;
        }

        if additions.iter().any(|column| column.physical_name == *physical_name && column.virtual_value) {
            continue;
        }
        link_index_sql.push(format!(
            r#"CREATE INDEX "{}" ON "{}"."{}" ("{}")"#,
            foreign_key_index_name(&stored_table_name, physical_name),
            physical_schema,
            stored_table_name,
            physical_name
        ));
    }

    let mut index_sql = generate_index_sql(
        &physical_schema,
        &stored_table_name,
        &prepared.indexes,
        &additions,
    )?;
    index_sql.extend(link_index_sql);
    for column in additions.iter().filter(|column| column.unique) {
        index_sql.push(crate::table_definition::managed_table::active_unique_index_sql(
            &column_unique_index_name(&stored_table_name, &column.physical_name),
            &physical_schema,
            &stored_table_name,
            &[column.physical_name.as_str()],
            None,
        ));
    }

    for sql in &index_sql {
        sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .execute(&mut **tx)
            .await
            .map_err(|e| crate::error::internal(format!("Index creation failed: {}", e)))?;
    }

    crate::search::enqueue_table_search_reindex(tx, &physical_schema, &stored_table_name)
        .await
        .map_err(|error| {
            crate::error::internal(format!("Failed to enqueue table search reindex: {error}"))
        })?;
    crate::column_types::conversion::record_declared(
        tx,
        table_def.id,
        resolved.schema_id,
        &prepared.conversions,
        &stored_columns,
    )
    .await?;
    if matches!(prepared.child_reference_creation, ChildReferenceCreation::Immediate)
        && prepared.conversions.iter().any(|rate| rate.inherit_owner_rate)
    {
        crate::column_types::inherited_rate::validate(tx, table_def.id).await?;
    }
    crate::ledgers::posting::record_declared(
        tx,
        table_def.id,
        &prepared.ledger_postings,
        &stored_columns,
    )
    .await?;
    crate::column_types::row_currency::validate_table(&mut **tx, table_def.id).await?;

    crate::capabilities::registry()
        .definition(
            tx,
            crate::capabilities::DefinitionPhase::AfterChange,
            crate::capabilities::DefinitionContext {
                schema_id: resolved.schema_id,
                profile_name: &physical_schema,
                table_definition_id: Some(table_def.id),
                table_name: &stored_table_name,
                global: resolved.is_global,
                profile_is_new: false,
            },
            &[],
            None,
        )
        .await?;
    crate::catalog::shared::link_paths::validate_definition(tx, table_def.id).await?;
    if !prepared.nonnegative_ledger_columns.is_empty() {
        let mut physical = std::collections::BTreeSet::new();
        for alias in &prepared.nonnegative_ledger_columns {
            let name = additions.iter()
                .find(|col| col.quantity_ledger && canonical_alias(&col.display_name) == canonical_alias(alias))
                .ok_or_else(|| crate::i18n::status(tonic::Code::InvalidArgument, "server-ledger-numeric-only"))?;
            physical.insert(name.physical_name.clone());
        }
        crate::table_definition::lifecycle_policy::restrict_added_ledgers(tx, table_def.id, physical).await?;
    }
    if !prepared.recipe_columns.is_empty() {
        crate::table_definition::recipe::record_added(
            tx,
            table_def.id,
            &prepared.recipe_columns,
            &prepared.recipe_aliases,
        )
        .await?;
    }
    Ok(TableDefinitionResponse {
        success: true,
        sql: format!("{}\n{}", alter_sql, index_sql.join("\n")),
    })
}

fn generate_alter_table_sql(
    profile_name: &str,
    table_name: &str,
    additions: &[SqlColumnAddition],
    link_relations: &std::collections::HashMap<String, String>,
) -> String {
    let clauses = additions
        .iter()
        .filter(|column| !column.virtual_value)
        .map(|column| {
            // A link brings its foreign key with it, exactly as it would had
            // the column been declared when the table was created.
            if column.field_type.link_target().is_some() {
                let linked_relation = link_relations
                    .get(&column.physical_name)
                    .expect("every prepared link has a resolved relation");
                return format!(
                    r#"ADD COLUMN "{}" {} CONSTRAINT "{}" REFERENCES {}(id), ADD COLUMN "{}" BIGINT"#,
                    column.physical_name,
                    column.sql_type,
                    foreign_key_name(&column.physical_name),
                    linked_relation,
                    link_version_column_name(&column.physical_name),
                );
            }
            let ledger_clause = crate::table_definition::models::ledger_default_clause(
                &column.field_type,
                column.quantity_ledger,
                column.boolean_ledger,
            );
            format!(
                r#"ADD COLUMN "{}" {}{}"#,
                column.physical_name, column.sql_type, ledger_clause
            )
        })
        .collect::<Vec<_>>();

    if clauses.is_empty() {
        return String::new();
    }
    format!(
        r#"ALTER TABLE "{}"."{}" {}"#,
        profile_name,
        table_name,
        clauses.join(", ")
    )
}

fn generate_index_sql(
    profile_name: &str,
    table_name: &str,
    indexes: &[String],
    additions: &[SqlColumnAddition],
) -> Result<Vec<String>, Status> {
    indexes
        .iter()
        .map(|display_name| {
            let column = additions
                .iter()
                .find(|column| &column.display_name == display_name)
                .ok_or_else(|| {
                    crate::i18n::status_args(
                        tonic::Code::InvalidArgument,
                        "server-template-25d8b0f138ea",
                        &[("v0", format!("{}", display_name))],
                    )
                })?;

            if column.virtual_value {
                return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-e1e3319036f6"));
            }
            Ok(format!(
                r#"CREATE INDEX "{}" ON "{}"."{}" ("{}")"#,
                column_index_name(table_name, &column.physical_name),
                profile_name,
                table_name,
                column.physical_name
            ))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use common::proto::kompress::table_definition::ColumnDefinition;
    use super::*;

    #[test]
    fn adding_company_links_generates_one_source_for_each_link() {
        let prepared = prepare_add_columns(AddTableColumnsRequest {
            profile_name: "source_test".into(), table_name: "parties".into(),
            columns: ["Customer", "Supplier"].into_iter().map(|name| ColumnDefinition {
                name: name.into(), field_type: "link(company_directory)".into(),
                ..Default::default()
            }).collect(),
            generated_aliases: vec![common::proto::kompress::table_definition::GeneratedColumnAlias {
                generated_name: "Customer source".into(), alias: "Customer search".into(),
            }],
            ..Default::default()
        }).unwrap();
        assert_eq!(prepared.columns.len(), 4);
        assert_eq!(prepared.columns[1].field_type, FieldType::CompanySource);
        assert_eq!(prepared.columns[1].display_name, "Customer search");
        assert_eq!(prepared.columns[1].generated_from.as_deref(), Some("Customer"));
        assert_eq!(prepared.columns[1].generated_role, Some("source"));
        assert_eq!(prepared.columns[3].generated_from.as_deref(), Some("Supplier"));
        assert!(prepared.required_modules.contains(&"company_directory"));
    }

    #[test]
    fn column_names_are_display_aliases_when_adding_columns() {
        let display_name = "Customer Total (€)";
        let prepared = prepare_add_columns(AddTableColumnsRequest {
            nonnegative_ledger_columns: Vec::new(),
            profile_name: "default".into(),
            table_name: "Invoices-2026".into(),
            columns: vec![ColumnDefinition {
                name: display_name.into(),
                field_type: "text".into(),
                ..Default::default()
            }],
            indexes: vec![display_name.into()],
            generated_aliases: Vec::new(),
        })
        .unwrap();

        assert_eq!(prepared.columns[0].display_name, display_name);
        assert_eq!(prepared.indexes, [display_name]);
    }
}
