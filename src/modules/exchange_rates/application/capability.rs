use sqlx::{PgPool, Postgres, Transaction};
use common::proto::komp_ac::table_definition::{ColumnDefinition, PostTableDefinitionRequest};
use tonic::Status;

use crate::capabilities::contracts::{Capability, RowInput, RowMutation};

#[derive(Clone, Copy)]
pub(crate) struct ExchangeRatesCapability;

pub(crate) struct RateDefinition {
    settings: Option<super::settings::PreparedProfileRateSettings>,
    custom_table: bool,
}

impl Capability for ExchangeRatesCapability {
    type DefinitionState = RateDefinition;
    type WriteState = ();
    type WriteOutput = ();
    type RowOptions = ();
    type ValueBinding = ();
    type IndexProjection = ();
    type PublicProjection = ();
    type ProfileBlueprint = super::blueprint::RateBlueprint;

    fn tables(&self) -> Vec<crate::catalog::module_tables::exposure::ExposedTable> {
        super::tables::declarations()
    }

    fn global_tables(&self) -> Vec<crate::catalog::module_tables::exposure::ExposedTable> {
        super::tables::global_declarations()
    }

    fn migrations(&self) -> Option<sqlx::migrate::Migrator> {
        Some(sqlx::migrate!("./migrations/modules/exchange_rates"))
    }

    async fn activate(&self, tx: &mut Transaction<'_, Postgres>, context: crate::capabilities::contracts::ModuleContext<'_>) -> Result<(), Status> {
        super::provision_profile(tx, context.schema_id, context.profile_name).await
    }

    async fn bootstrap(&self, tx: &mut Transaction<'_, Postgres>, context: crate::capabilities::contracts::ModuleContext<'_>) -> Result<(), Status> {
        self.activate(tx, context).await
    }

    fn row_write_tables(&self) -> &'static [&'static str] {
        &[super::CUSTOM_EXCHANGE_RATES_TABLE_NAME]
    }

    fn system_tables(&self) -> &'static [crate::capabilities::contracts::SystemTablePolicy] {
        super::storage::SYSTEM_TABLES
    }

    fn id(&self) -> &'static str {
        "exchange_rates"
    }

    fn profile_blueprint(&self) -> Option<Self::ProfileBlueprint> {
        Some(super::blueprint::RateBlueprint)
    }

    async fn profile_copy(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: crate::capabilities::contracts::ProfileCopyPhase,
        context: &crate::capabilities::contracts::ProfileCopyContext<'_>,
    ) -> Result<(), Status> {
        super::profile::copy(tx, phase, context).await
    }

    fn validate_public_definition(&self, request: &PostTableDefinitionRequest) -> Result<(), Status> {
        if common::alias::canonical_table_name(&request.table_name) == crate::modules::exchange_rates::CUSTOM_EXCHANGE_RATES_TABLE_NAME {
            return Err(Status::failed_precondition("custom_exchange_rates must be created with CreateCustomExchangeRatesTable"));
        }
        Ok(())
    }

    fn validate_table_rename(&self, new_name: &str) -> Result<(), Status> {
        if common::alias::canonical_table_name(new_name) == crate::modules::exchange_rates::CUSTOM_EXCHANGE_RATES_TABLE_NAME {
            return Err(Status::invalid_argument("Table name 'custom_exchange_rates' is reserved"));
        }
        Ok(())
    }

    async fn column_restrictions(
        &self,
        connection: &mut sqlx::PgConnection,
        table_definition_id: i64,
    ) -> Result<Vec<(i64, crate::capabilities::contracts::ColumnRestrictions)>, Status> {
        let columns = sqlx::query_as::<_, (i64, String)>(
            r#"SELECT column_definition.id, column_definition.display_name
                   FROM table_definition_columns column_definition
                   JOIN table_definitions definition
                     ON definition.id = column_definition.table_definition_id
                   WHERE definition.id = $1
                     AND definition.table_name = $2"#,
        )
        .bind(table_definition_id)
        .bind(crate::modules::exchange_rates::CUSTOM_EXCHANGE_RATES_TABLE_NAME)
        .fetch_all(connection)
        .await
        .map_err(|error| crate::error::internal(format!("Exchange-rate column restrictions lookup failed: {error}")))?;
        Ok(columns.into_iter().map(|(id, name)| (id, crate::capabilities::contracts::ColumnRestrictions {
            required: name != "note",
            rename_error: matches!(name.as_str(), "rate_date" | "accounting_currency" | "accounting_units" | "foreign_currency" | "foreign_units" | "note").then_some("Core custom_exchange_rates columns cannot be renamed"),
            remove_error: None,
            manual_index: Default::default(),
        })).collect())
    }

    fn prepare_definition(&self, request: &mut PostTableDefinitionRequest, global: bool) -> Result<Option<Self::DefinitionState>, Status> {
        let custom_table = common::alias::canonical_table_name(&request.table_name) == crate::modules::exchange_rates::CUSTOM_EXCHANGE_RATES_TABLE_NAME;
        if custom_table {
            if global {
                return Err(Status::invalid_argument("custom_exchange_rates must belong to one profile"));
            }
            validate_custom_exchange_rate_columns(&request.columns)?;
        }
        let currency = if request.accounting_currency.is_empty() {
            None
        } else {
            Some(crate::column_types::money::normalize_currency_code(&request.accounting_currency)?)
        };
        let settings = match (currency.as_deref(), request.rate_source_id.as_str()) {
            (Some(currency), source_id) if !source_id.is_empty() => Some(
                super::settings::prepare_profile_rate_settings(currency, source_id, &request.foreign_currencies)?,
            ),
            (None, "") if request.foreign_currencies.is_empty() => None,
            (Some(_), "") => None,
            _ => return Err(Status::invalid_argument("accounting_currency and rate_source_id must be supplied together")),
        };
        Ok(Some(RateDefinition { settings, custom_table }))
    }

    fn column_policy(&self, column: &ColumnDefinition, state: Option<&Self::DefinitionState>) -> Result<crate::capabilities::contracts::ColumnPolicy, Status> {
        Ok(crate::capabilities::contracts::ColumnPolicy {
            required: state.is_some_and(|definition| definition.custom_table) && column.name != "note",
            physical_name: None,
        })
    }

    async fn definition(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: crate::capabilities::contracts::DefinitionPhase,
        context: crate::capabilities::contracts::DefinitionContext<'_>,
        _columns: &[crate::table_definition::managed_table::ManagedColumnDefinition],
        state: Option<&Self::DefinitionState>,
    ) -> Result<(), Status> {
        let Some(definition) = state else { return Ok(()); };
        if phase == crate::capabilities::contracts::DefinitionPhase::ProfileCreated && !context.global {
            let settings = definition.settings.as_ref().ok_or_else(|| Status::invalid_argument(format!(
                "Creating profile '{}' requires accounting_currency and an initial rate source", context.profile_name,
            )))?;
            super::settings::insert_initial_currencies(tx, context.schema_id, settings).await?;
        }
        if phase == crate::capabilities::contracts::DefinitionPhase::AfterCreate && definition.custom_table {
            super::constrain_custom_rate_table(tx, context.profile_name, context.table_definition_id.ok_or_else(|| crate::error::internal("Created table has no ID"))?).await?;
        }
        Ok(())
    }

    async fn row_input(
        &self,
        _pool: &PgPool,
        input: &mut RowInput<'_, Self::RowOptions>,
    ) -> Result<(), Status> {
        if input.table.table_name == crate::modules::exchange_rates::CUSTOM_EXCHANGE_RATES_TABLE_NAME {
            match input.mutation {
                RowMutation::Insert => {
                    super::validate_custom_rate_post_input(input.data, input.names)?
                }
                RowMutation::Update => {
                    super::validate_custom_rate_put_input(input.data, input.names)?
                }
                RowMutation::Delete => {}
            }
        }
        Ok(())
    }

    fn storage_error(&self, error: &sqlx::Error, _state: Option<&Self::WriteState>) -> Option<Status> {
        super::duplicate_custom_rate_status(error)
    }
}

fn validate_custom_exchange_rate_columns(columns: &[ColumnDefinition]) -> Result<(), Status> {
    const REQUIRED_COLUMNS: [(&str, &str); 6] = [
        ("rate_date", "date"),
        ("accounting_currency", "text"),
        ("accounting_units", "numeric"),
        ("foreign_currency", "text"),
        ("foreign_units", "numeric"),
        ("note", "text"),
    ];
    if columns.len() != REQUIRED_COLUMNS.len()
        || REQUIRED_COLUMNS.iter().any(|(name, field_type)| {
            !columns.iter().any(|column| {
                column.name == *name && column.field_type.eq_ignore_ascii_case(field_type)
            })
        })
    {
        return Err(Status::invalid_argument(
            "custom_exchange_rates must define exactly the direct quote fields and note",
        ));
    }
    Ok(())
}
