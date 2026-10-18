use std::collections::{HashMap, HashSet};

use common::proto::komp_ac::pricing as api;
use common::proto::komp_ac::table_definition::ColumnDefinition;
use prost_types::value::Kind;
use sqlx::{PgConnection, Row};
use tonic::Status;

use crate::auth::rbac::{self, action};
use crate::catalog::shared::column_mapping::load_table_column_mappings;
use crate::catalog::shared::row_data::{ColumnNames, PhysicalRow};
use crate::catalog::shared::{read_plan_cache, table_resolution, table_source};
use crate::column_types::money::format_decimal;
use crate::db::DatabaseContext;
use crate::tables_data::operations::link_projections;

use super::assignments::AssignmentSource;
use super::binding::Binding;
use super::decisions::DecisionEvidence;
use super::evaluation::{ConversionEvidence, InputState, QuoteEvidence};
use super::{configuration, evaluation, model, records, source, tables};

pub(super) async fn table_reference(
    connection: &mut PgConnection,
    table_id: i64,
) -> Result<api::TableReference, Status> {
    let table = table_source::load(connection, table_id).await?;
    Ok(api::TableReference {
        id: table_id,
        profile_name: table.schema,
        table_name: table.relation,
    })
}

async fn readable_reference(
    connection: &mut PgConnection,
    role: &str,
    table_id: i64,
) -> Result<Option<api::TableReference>, Status> {
    match rbac::authorize_catalogue_read_on(&mut *connection, role, table_id).await {
        Ok(()) => table_reference(connection, table_id).await.map(Some),
        Err(error)
            if error.code() == tonic::Code::PermissionDenied
                || error.code() == tonic::Code::NotFound =>
        {
            Ok(None)
        }
        Err(error) => Err(error),
    }
}

async fn profile(connection: &mut PgConnection, name: &str) -> Result<i64, Status> {
    table_resolution::require_data_scope(connection, name).await
}

async fn binding_ids(
    connection: &mut PgConnection,
    schema_id: i64,
    table_id: i64,
) -> Result<Vec<i64>, Status> {
    sqlx::query_scalar("SELECT id FROM pricing_bindings WHERE schema_id = $1 AND sale_table_id = $2 AND enabled = TRUE AND deleted = FALSE ORDER BY id")
        .bind(schema_id).bind(table_id).fetch_all(connection).await.map_err(crate::error::internal)
}

fn binding_description(binding: &Binding) -> api::PricingBinding {
    let field = |role: api::PricingFieldRole,
                 column: &source::SourceColumn,
                 via: Option<&source::SourceColumn>| api::PricingField {
        role: role as i32,
        column_id: column.id,
        column_name: column.alias.clone(),
        via_column_id: via.map(|column| column.id),
        via_column_name: via.map(|column| column.alias.clone()),
    };
    let mut fields = vec![
        field(api::PricingFieldRole::Item, &binding.item, None),
        field(api::PricingFieldRole::Quantity, &binding.quantity, None),
        field(
            api::PricingFieldRole::Date,
            &binding.date.column,
            binding.date.via.as_ref(),
        ),
        field(api::PricingFieldRole::Price, &binding.price, None),
    ];
    if let Some(customer) = &binding.customer {
        fields.push(field(
            api::PricingFieldRole::Customer,
            &customer.column,
            customer.via.as_ref(),
        ));
    }
    api::PricingBinding {
        id: binding.id,
        revision: binding.revision,
        name: binding.name.clone(),
        fields,
        currency: binding.price.currency.clone().unwrap_or_default(),
        manual_price: match binding.policy.manual {
            model::ManualPricePolicy::Allowed => api::ManualPricePolicy::Allowed,
            model::ManualPricePolicy::Forbidden => api::ManualPricePolicy::Forbidden,
        } as i32,
        missing_price: match binding.policy.missing {
            model::MissingPricePolicy::AllowManual => api::MissingPricePolicy::AllowManual,
            model::MissingPricePolicy::RequireMatch => api::MissingPricePolicy::RequireMatch,
        } as i32,
        require_manual_reason: binding.policy.require_manual_reason,
        rounding: binding.policy.rounding as i32,
    }
}

pub(super) async fn setup(
    database: &DatabaseContext,
    role: &str,
    input: api::GetPricingSetupRequest,
) -> Result<api::PricingSetup, Status> {
    if let Some(table) = &input.sale_table_name {
        rbac::authorize_table_for_role_any(
            database,
            role,
            &input.profile_name,
            table,
            &[action::READ, action::INSERT, action::UPDATE],
        )
        .await?;
    }
    let _read_plans = read_plan_cache::read(database).await;
    let mut connection = database.acquire().await.map_err(crate::error::internal)?;
    let schema_id = profile(&mut connection, &input.profile_name).await?;
    let selected =
        crate::capabilities::for_profile_on(&mut connection, &input.profile_name).await?;
    if !selected.contains("pricing") {
        return Ok(api::PricingSetup::default());
    }
    let mut result = api::PricingSetup {
        enabled: true,
        ..Default::default()
    };
    let config: Vec<i64> = sqlx::query_scalar("SELECT id FROM table_definitions WHERE schema_id = $1 AND table_name = ANY($2) AND deleted = FALSE ORDER BY id")
        .bind(schema_id).bind(tables::EDITABLE).fetch_all(&mut *connection).await.map_err(crate::error::internal)?;
    for id in config {
        if let Some(table) = readable_reference(&mut connection, role, id).await? {
            result.configuration_tables.push(table);
        }
    }
    if result
        .configuration_tables
        .iter()
        .any(|table| table.table_name == tables::SOURCES)
    {
        let sources = sqlx::query("SELECT id, name FROM pricing_sources WHERE schema_id = $1 AND deleted = FALSE ORDER BY id")
            .bind(schema_id).fetch_all(&mut *connection).await.map_err(crate::error::internal)?;
        for row in sources {
            let id: i64 = row.try_get("id").map_err(crate::error::internal)?;
            let source = source::PriceSource::load(&mut connection, schema_id, id).await?;
            let entries = readable_reference(&mut connection, role, source.table_id).await?;
            let assignments =
                match AssignmentSource::load(&mut connection, schema_id, &source).await? {
                    Some(assignment) => {
                        readable_reference(&mut connection, role, assignment.table_id).await?
                    }
                    None => None,
                };
            result.sources.push(api::PricingSource {
                id,
                name: row.try_get("name").map_err(crate::error::internal)?,
                entries,
                list_column_name: source.list.alias,
                assignments,
            });
        }
    }
    if let Some(table) = input.sale_table_name {
        let resolved =
            table_resolution::resolve_visible_table(&mut *connection, &input.profile_name, &table)
                .await?;
        for id in binding_ids(&mut connection, schema_id, resolved.table_definition_id).await? {
            result.bindings.push(binding_description(
                &Binding::load(&mut connection, schema_id, id).await?,
            ));
        }
    }
    Ok(result)
}

async fn authorize_inputs(
    connection: &mut PgConnection,
    role: &str,
    binding: &Binding,
) -> Result<(), Status> {
    let mut targets = HashSet::from([binding.item.require_link()?]);
    if let Some(customer) = &binding.customer {
        targets.insert(customer.column.require_link()?);
        if let Some(via) = &customer.via {
            targets.insert(via.require_link()?);
        }
    }
    if let Some(via) = &binding.date.via {
        targets.insert(via.require_link()?);
    }
    for table in targets {
        rbac::authorize_catalogue_read_on(&mut *connection, role, table).await?;
    }
    Ok(())
}

pub(super) async fn preview(
    database: &DatabaseContext,
    role: &str,
    input: api::PreviewPricingRequest,
) -> Result<api::PreviewPricingResponse, Status> {
    if input.record_id.is_some_and(|id| id <= 0)
        || input
            .expected_revision
            .is_some_and(|revision| revision <= 0)
        || input.record_id.is_some() != input.expected_revision.is_some()
    {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-9dd7ec679095",
        ));
    }
    rbac::authorize_table_for_role_any(
        database,
        role,
        &input.profile_name,
        &input.table_name,
        &[action::READ, action::INSERT, action::UPDATE],
    )
    .await?;
    if input.record_id.is_some() {
        rbac::authorize_table_for_role(
            database,
            role,
            &input.profile_name,
            &input.table_name,
            action::READ,
        )
        .await?;
    }
    let _read_plans = read_plan_cache::read(database).await;
    let mut tx = database.begin().await.map_err(crate::error::internal)?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .execute(&mut *tx)
        .await
        .map_err(crate::error::internal)?;
    crate::capabilities::for_profile_on(&mut tx, &input.profile_name)
        .await?
        .require_modules(&["pricing"])?;
    let schema_id = profile(&mut tx, &input.profile_name).await?;
    let resolved =
        table_resolution::resolve_visible_table(&mut *tx, &input.profile_name, &input.table_name)
            .await?;
    let table_id = resolved.table_definition_id;
    let mappings = load_table_column_mappings(&mut *tx, table_id, &[])
        .await
        .map_err(crate::error::internal)?;
    let names = ColumnNames::from_mappings(&mappings)?;
    let mut data = PhysicalRow::from_public(input.data, &names, &[])?;
    let columns: Vec<_> = mappings
        .iter()
        .map(|column| ColumnDefinition {
            name: column.physical_name.clone(),
            field_type: column.field_type.clone(),
            ..Default::default()
        })
        .collect();
    let current = match input.record_id {
        Some(id) => {
            let row = records::read(&mut tx, table_id, id, None).await?;
            if records::id(&row, "row_revision")? != input.expected_revision.unwrap_or_default() {
                return Err(crate::i18n::status(
                    tonic::Code::Aborted,
                    "server-96badaa5b8fa",
                ));
            }
            Some(row)
        }
        None => None,
    };
    let mut bindings = Vec::new();
    let mut relevant = HashSet::new();
    for id in binding_ids(&mut tx, schema_id, table_id).await? {
        let binding = Binding::load(&mut tx, schema_id, id).await?;
        authorize_inputs(&mut tx, role, &binding).await?;
        relevant.extend([
            binding.item.physical.clone(),
            binding.quantity.physical.clone(),
        ]);
        relevant.insert(
            binding
                .date
                .via
                .as_ref()
                .unwrap_or(&binding.date.column)
                .physical
                .clone(),
        );
        if let Some(customer) = &binding.customer {
            relevant.insert(
                customer
                    .via
                    .as_ref()
                    .unwrap_or(&customer.column)
                    .physical
                    .clone(),
            );
        }
        bindings.push(binding);
    }
    data.retain(|physical, _| relevant.contains(physical));
    let accepted_versions = link_projections::extract_accepted_versions(&mut data, &columns)?;
    let links = link_projections::resolve_writes_with_versions(
        &mut tx,
        table_id,
        &data,
        current.as_ref(),
        &accepted_versions,
    )
    .await?;
    let mut row = current.unwrap_or_else(|| PhysicalRow::from_storage(HashMap::new()));
    for (physical, value) in data.iter() {
        let value = match &value.kind {
            None | Some(Kind::NullValue(_)) => String::new(),
            Some(Kind::StringValue(value)) => value.clone(),
            Some(Kind::NumberValue(value))
                if mappings.iter().any(|column| {
                    column.physical_name == *physical
                        && matches!(
                            column.field_type.to_ascii_lowercase().as_str(),
                            "int" | "bigint"
                        )
                }) =>
            {
                value.to_string()
            }
            _ => {
                return Err(crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-8569ce0a70b4",
                    &[("v0", format!("{}", names.alias(physical)?))],
                ));
            }
        };
        row.insert(physical.clone(), value);
    }
    for (physical, version) in links.versions {
        row.insert(
            physical,
            version
                .map(|version| version.to_string())
                .unwrap_or_default(),
        );
    }
    for projection in links.projections {
        row.insert(
            projection.output_physical_name,
            projection.value.unwrap_or_default(),
        );
    }
    let mut conversions = HashMap::new();
    for conversion in input.conversions {
        if !bindings
            .iter()
            .any(|binding| binding.id == conversion.binding_id)
            || conversions.contains_key(&conversion.binding_id)
        {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-58a393d7fe41",
            ));
        }
        conversions.insert(
            conversion.binding_id,
            conversion.options.ok_or_else(|| {
                crate::i18n::status(tonic::Code::InvalidArgument, "server-e1536e3865ef")
            })?,
        );
    }
    configuration::lock(&mut tx, schema_id).await?;
    let mut prices = Vec::with_capacity(bindings.len());
    for binding in bindings {
        let input = evaluation::input(&mut tx, &binding, &row).await?;
        let mut result = api::PricePreview {
            binding_id: binding.id,
            ..Default::default()
        };
        match input {
            InputState::Incomplete { column_ids } => {
                result.outcome = api::PricingOutcome::Incomplete as i32;
                result.missing_column_ids = column_ids;
            }
            InputState::Ready(input) => {
                let quote = evaluation::quote(
                    &mut tx,
                    schema_id,
                    &resolved.schema_name,
                    &binding,
                    input,
                    conversions.remove(&binding.id),
                )
                .await?;
                result.fingerprint = quote.evidence.fingerprint()?;
                result.outcome = if quote.evidence.suggested_amount.is_some() {
                    api::PricingOutcome::Suggested
                } else {
                    api::PricingOutcome::NoMatch
                } as i32;
                result.suggested_price = suggested_money(&quote.evidence);
                result.rule = explanation(&mut tx, role, schema_id, &quote.evidence).await?;
                result.conversion = quote
                    .evidence
                    .conversion
                    .as_ref()
                    .map(conversion_explanation);
            }
        }
        prices.push(result);
    }
    tx.rollback().await.map_err(crate::error::internal)?;
    Ok(api::PreviewPricingResponse { prices })
}

fn suggested_money(quote: &QuoteEvidence) -> Option<api::MoneyAmount> {
    quote
        .suggested_amount
        .as_ref()
        .map(|amount| api::MoneyAmount {
            amount: amount.clone(),
            currency: quote.input.currency.clone(),
        })
}

async fn explanation(
    connection: &mut PgConnection,
    role: &str,
    schema: i64,
    quote: &QuoteEvidence,
) -> Result<Option<api::RuleExplanation>, Status> {
    let Some(rule) = &quote.rule else {
        return Ok(None);
    };
    let entry = readable_reference(&mut *connection, role, rule.entry_table_id)
        .await?
        .map(|table| api::RecordReference {
            table: Some(table),
            row_id: rule.entry_id,
        });
    let list_table: Option<i64> = sqlx::query_scalar("SELECT id FROM table_definitions WHERE schema_id = $1 AND table_name = $2 AND deleted = FALSE")
        .bind(schema).bind(tables::LISTS).fetch_optional(&mut *connection).await.map_err(crate::error::internal)?;
    let list = match list_table {
        Some(id) => readable_reference(&mut *connection, role, id)
            .await?
            .map(|table| api::RecordReference {
                table: Some(table),
                row_id: rule.list_id,
            }),
        None => None,
    };
    Ok(Some(api::RuleExplanation {
        customer_specific: rule.customer_specific,
        minimum_quantity: rule.minimum_quantity.clone(),
        list_name: if list.is_some() {
            rule.list_name.clone()
        } else {
            String::new()
        },
        list_revision: rule.list_revision,
        original_price: Some(api::MoneyAmount {
            amount: rule.original_amount.clone(),
            currency: rule.original_currency.clone(),
        }),
        entry,
        list,
    }))
}

fn conversion_explanation(value: &ConversionEvidence) -> api::ConversionExplanation {
    api::ConversionExplanation {
        provider: value.module_id.clone(),
        source: value.source_id.clone(),
        method: value.method.clone(),
        rate_date: value.rate_date.clone(),
        target_units: value.target_units.clone(),
        source_units: value.source_units.clone(),
        reason: value.reason.clone(),
    }
}

pub(super) async fn history(
    database: &DatabaseContext,
    role: &str,
    input: api::GetPricingHistoryRequest,
) -> Result<api::PricingHistory, Status> {
    if input.record_id <= 0
        || input.before_decision_id.is_some_and(|id| id <= 0)
        || input.through_revision < 0
    {
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-411a9675c530",
        ));
    }
    let limit = match input.limit {
        0 => 50,
        1..=200 => input.limit,
        _ => {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-105dfacbc333",
            ));
        }
    };
    let resolved = rbac::guard::authorize_table_read_for_role(
        database,
        role,
        &input.profile_name,
        &input.table_name,
    )
    .await?;
    let _read_plans = read_plan_cache::read(database).await;
    let mut connection = database.acquire().await.map_err(crate::error::internal)?;
    let schema = profile(&mut connection, &input.profile_name).await?;
    let rows = sqlx::query(
        "SELECT decision.id, decision.binding_id, binding.price_column_id, decision.sale_revision,
                decision.origin, decision.accepted_amount, decision.currency, decision.reason,
                decision.evidence, decision.created_at, decision.selected_by::TEXT
         FROM pricing_decisions decision
         JOIN pricing_bindings binding ON binding.id = decision.binding_id AND binding.schema_id = decision.schema_id
         WHERE decision.schema_id = $1 AND decision.sale_table_id = $2 AND decision.sale_row_id = $3
           AND ($4::BIGINT IS NULL OR decision.id < $4) AND ($5::BIGINT = 0 OR decision.sale_revision <= $5)
         ORDER BY decision.id DESC LIMIT $6",
    ).bind(schema).bind(resolved.table_definition_id).bind(input.record_id).bind(input.before_decision_id)
        .bind(input.through_revision).bind(i64::from(limit) + 1).fetch_all(&mut *connection).await.map_err(crate::error::internal)?;
    let has_more = rows.len() > limit as usize;
    let mut decisions = Vec::new();
    for row in rows.into_iter().take(limit as usize) {
        let evidence: DecisionEvidence =
            serde_json::from_value(row.try_get("evidence").map_err(crate::error::internal)?)
                .map_err(|_| crate::i18n::status(tonic::Code::DataLoss, "server-6335bf7bfcc4"))?;
        if evidence.quote.version != 1 {
            return Err(crate::i18n::status(
                tonic::Code::DataLoss,
                "server-140c8f3c20e9",
            ));
        }
        let origin = match model::PriceOrigin::parse(
            &row.try_get::<String, _>("origin")
                .map_err(crate::error::internal)?,
        )? {
            model::PriceOrigin::Rule => api::PriceOrigin::Rule,
            model::PriceOrigin::Manual => api::PriceOrigin::Manual,
            model::PriceOrigin::Retained => api::PriceOrigin::Retained,
        };
        let accepted = crate::column_types::stored_money::read_money_pair(
            &row,
            "accepted_amount",
            "currency",
        )?;
        decisions.push(api::PricingDecision {
            id: row.try_get("id").map_err(crate::error::internal)?,
            binding_id: row.try_get("binding_id").map_err(crate::error::internal)?,
            price_column_id: row
                .try_get("price_column_id")
                .map_err(crate::error::internal)?,
            sale_revision: row
                .try_get("sale_revision")
                .map_err(crate::error::internal)?,
            origin: origin as i32,
            accepted_price: Some(api::MoneyAmount {
                amount: format_decimal(accepted.amount()),
                currency: accepted.currency().iso_alpha_code.to_owned(),
            }),
            suggested_price: suggested_money(&evidence.quote),
            reason: row
                .try_get::<Option<String>, _>("reason")
                .map_err(crate::error::internal)?
                .unwrap_or_default(),
            pricing_date: evidence.quote.input.date.clone(),
            quantity: evidence.quote.input.quantity.clone(),
            rule: explanation(&mut connection, role, schema, &evidence.quote).await?,
            conversion: evidence
                .quote
                .conversion
                .as_ref()
                .map(conversion_explanation),
            created_at: row
                .try_get::<jiff_sqlx::Timestamp, _>("created_at")
                .map_err(crate::error::internal)?
                .to_jiff()
                .to_string(),
            selected_by: row.try_get("selected_by").map_err(crate::error::internal)?,
            previous_decision_id: evidence.previous_decision_id,
        });
    }
    Ok(api::PricingHistory {
        decisions,
        has_more,
    })
}
