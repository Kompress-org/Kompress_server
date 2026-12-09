use std::collections::HashMap;

use common::proto::kompress::pricing::{CreatePricingTablesRequest, CreatePricingTablesResponse};
use common::field_type::FieldType;
use crate::table_definition::models::{ColumnDeclaration, TableDefinitionRequest};
use sqlx::{Postgres, Transaction};
use tonic::Status;

use crate::catalog::shared::{read_plan_cache, table_resolution, table_source};
use crate::db::DatabaseContext;
use crate::table_definition::operations::post_table_definition::{
    execute_table_definition, prepare_table_definition, validate_user_profile,
};

use super::{api, source, tables};

async fn target(
    tx: &mut Transaction<'_, Postgres>,
    profile: &str,
    id: i64,
) -> Result<String, Status> {
    let table = table_source::load(&mut **tx, id).await?;
    let visible =
        table_resolution::resolve_visible_table(&mut **tx, profile, &table.relation).await?;
    if visible.table_definition_id != id {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-2137778ec8d7",
        ));
    }
    Ok(table.relation)
}

fn column(name: &str, field_type: FieldType, required: bool) -> ColumnDeclaration {
    ColumnDeclaration {
        required,
        ..ColumnDeclaration::new(name, field_type)
    }
}

pub(super) async fn create(
    database: &DatabaseContext,
    input: CreatePricingTablesRequest,
) -> Result<CreatePricingTablesResponse, Status> {
    let profile = validate_user_profile(&input.profile_name)?;
    crate::column_types::money::require_iso_currency_code(&input.currency)
        .map_err(Status::invalid_argument)?;
    if input.assignment_table_name.is_some() && input.customer_table_id.is_none() {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-49c6dd17680a",
        ));
    }
    let schema_change = read_plan_cache::begin_schema_change(database).await;
    let mut tx = database.begin().await.map_err(crate::error::internal)?;
    crate::capabilities::runtime::configuration::lock_configuration(&mut tx).await?;
    let modules = crate::capabilities::for_profile_on(&mut tx, &profile).await?;
    modules.require_modules(&["pricing"])?;
    table_resolution::require_data_scope(&mut *tx, &profile).await?;
    let item = target(&mut tx, &profile, input.item_table_id).await?;
    let customer = match input.customer_table_id {
        Some(id) => Some(target(&mut tx, &profile, id).await?),
        None => None,
    };
    let mut columns = vec![
        column("Price list", FieldType::Link(tables::LISTS.into()), true),
        column("Item", FieldType::Link(item), true),
        column("Minimum quantity", FieldType::Numeric, true),
        ColumnDeclaration {
            currency: input.currency.clone(),
            ..column("Unit price", FieldType::Money, true)
        },
        column("Valid from", FieldType::Date, false),
        column("Valid until", FieldType::Date, false),
    ];
    if let Some(customer) = &customer {
        columns.push(column("Customer", FieldType::Link(customer.clone()), false));
    }
    let definition = TableDefinitionRequest {
        profile_name: profile.clone(),
        table_name: input.entry_table_name.clone(),
        columns,
        row_display_columns: vec![
            "Item".into(),
            "Minimum quantity".into(),
            "Unit price".into(),
        ],
        ..Default::default()
    };
    crate::capabilities::registry().validate_public_definition(&definition)?;
    execute_table_definition(&mut tx, prepare_table_definition(definition, &modules)?).await?;
    let entry =
        table_resolution::resolve_visible_table(&mut *tx, &profile, &input.entry_table_name)
            .await?;
    let mut result = CreatePricingTablesResponse {
        tables: vec![api::table_reference(&mut tx, entry.table_definition_id).await?],
        source_values: HashMap::new(),
    };
    result.source_values.insert(
        "entry_table_id".into(),
        entry.table_definition_id.to_string(),
    );
    let columns = source::columns(&mut *tx, entry.table_definition_id).await?;
    for (field, name) in [
        ("list_column_id", "Price list"),
        ("item_column_id", "Item"),
        ("quantity_column_id", "Minimum quantity"),
        ("price_column_id", "Unit price"),
        ("valid_from_column_id", "Valid from"),
        ("valid_until_column_id", "Valid until"),
        ("customer_column_id", "Customer"),
    ] {
        if let Some(column) = columns.iter().find(|column| column.display_name == name) {
            result
                .source_values
                .insert(field.into(), column.id.to_string());
        }
    }
    if let Some(name) = &input.assignment_table_name {
        let customer = customer.ok_or_else(|| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-7f40652960d8")
        })?;
        let definition = TableDefinitionRequest {
            profile_name: profile.clone(),
            table_name: name.clone(),
            columns: vec![
                column("Customer", FieldType::Link(customer.clone()), true),
                column("Price list", FieldType::Link(tables::LISTS.into()), true),
                column("Valid from", FieldType::Date, false),
                column("Valid until", FieldType::Date, false),
            ],
            row_display_columns: vec!["Customer".into(), "Price list".into()],
            ..Default::default()
        };
        crate::capabilities::registry().validate_public_definition(&definition)?;
        execute_table_definition(&mut tx, prepare_table_definition(definition, &modules)?).await?;
        let assignment = table_resolution::resolve_visible_table(&mut *tx, &profile, name).await?;
        result
            .tables
            .push(api::table_reference(&mut tx, assignment.table_definition_id).await?);
        result.source_values.insert(
            "assignment_table_id".into(),
            assignment.table_definition_id.to_string(),
        );
        let columns = source::columns(&mut *tx, assignment.table_definition_id).await?;
        for (field, name) in [
            ("assignment_customer_column_id", "Customer"),
            ("assignment_list_column_id", "Price list"),
            ("assignment_from_column_id", "Valid from"),
            ("assignment_until_column_id", "Valid until"),
        ] {
            let column = columns
                .iter()
                .find(|column| column.display_name == name)
                .ok_or_else(|| crate::i18n::status(tonic::Code::Internal, "server-ddd955e1ecc6"))?;
            result
                .source_values
                .insert(field.into(), column.id.to_string());
        }
    }
    let sources_table =
        table_resolution::resolve_visible_table(&mut *tx, &profile, tables::SOURCES).await?;
    let source_columns = source::columns(&mut *tx, sources_table.table_definition_id).await?;
    result.source_values = result
        .source_values
        .into_iter()
        .map(|(physical, value)| {
            let column = source_columns
                .iter()
                .find(|column| column.physical_name == physical)
                .ok_or_else(|| crate::i18n::status(tonic::Code::Internal, "server-2f54ff781406"))?;
            Ok((column.display_name.clone(), value))
        })
        .collect::<Result<HashMap<_, _>, Status>>()?;
    schema_change
        .commit(tx)
        .await
        .map_err(crate::error::internal)?;
    Ok(result)
}
