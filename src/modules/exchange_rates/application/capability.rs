use common::proto::komp_ac::table_definition::PostTableDefinitionRequest;
use sqlx::{PgPool, Postgres, Transaction};
use tonic::Status;

use crate::capabilities::contracts::{Capability, RowInput, RowMutation};

#[derive(Clone, Copy)]
pub(crate) struct ExchangeRatesCapability;

pub(crate) struct RateDefinition {
    settings: Option<super::settings::PreparedProfileRateSettings>,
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

    async fn activate(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: crate::capabilities::contracts::ModuleContext<'_>,
    ) -> Result<(), Status> {
        super::provision_profile(tx, context.schema_id, context.profile_name).await?;
        if !context.global {
            crate::modules::accounting::periods::revaluation_setup::provision_currency(
                tx,
                context.schema_id,
                context.profile_name,
            )
            .await?;
        }
        Ok(())
    }

    async fn bootstrap(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: crate::capabilities::contracts::ModuleContext<'_>,
    ) -> Result<(), Status> {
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

    fn validate_public_definition(
        &self,
        request: &PostTableDefinitionRequest,
    ) -> Result<(), Status> {
        if common::alias::canonical_table_name(&request.table_name)
            == crate::modules::exchange_rates::CUSTOM_EXCHANGE_RATES_TABLE_NAME
        {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-21d621ce1220",
            ));
        }
        Ok(())
    }

    fn validate_table_rename(&self, new_name: &str) -> Result<(), Status> {
        if common::alias::canonical_table_name(new_name)
            == crate::modules::exchange_rates::CUSTOM_EXCHANGE_RATES_TABLE_NAME
        {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-c5636a5799d0",
            ));
        }
        Ok(())
    }

    async fn column_restrictions(
        &self,
        connection: &mut sqlx::PgConnection,
        table_definition_id: i64,
    ) -> Result<Vec<(i64, crate::capabilities::contracts::ColumnRestrictions)>, Status> {
        let columns = sqlx::query_as::<_, (i64, String)>(
            r#"SELECT column_definition.id, column_definition.physical_name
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
        .map_err(|error| {
            crate::error::internal(format!(
                "Exchange-rate column restrictions lookup failed: {error}"
            ))
        })?;
        Ok(columns
            .into_iter()
            .map(|(id, name)| {
                (
                    id,
                    crate::capabilities::contracts::ColumnRestrictions {
                        required: name != "note",
                        rename_error: matches!(
                            name.as_str(),
                            "rate_date"
                                | "accounting_currency"
                                | "accounting_units"
                                | "foreign_currency"
                                | "foreign_units"
                                | "note"
                        )
                        .then_some("Core custom_exchange_rates columns cannot be renamed"),
                        remove_error: None,
                        manual_index: Default::default(),
                    },
                )
            })
            .collect())
    }

    fn prepare_definition(
        &self,
        request: &mut PostTableDefinitionRequest,
        _global: bool,
    ) -> Result<Option<Self::DefinitionState>, Status> {
        if common::alias::canonical_table_name(&request.table_name)
            == super::CUSTOM_EXCHANGE_RATES_TABLE_NAME
        {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-21d621ce1220",
            ));
        }
        let currency = if request.accounting_currency.is_empty() {
            None
        } else {
            Some(crate::column_types::money::normalize_currency_code(
                &request.accounting_currency,
            )?)
        };
        let settings = match (currency.as_deref(), request.rate_source_id.as_str()) {
            (Some(currency), source_id) if !source_id.is_empty() => {
                Some(super::settings::prepare_profile_rate_settings(
                    currency,
                    source_id,
                    &request.foreign_currencies,
                )?)
            }
            (None, "") if request.foreign_currencies.is_empty() => None,
            (Some(_), "") => None,
            _ => {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-3755fdafb829",
                ));
            }
        };
        Ok(Some(RateDefinition { settings }))
    }

    async fn definition(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: crate::capabilities::contracts::DefinitionPhase,
        context: crate::capabilities::contracts::DefinitionContext<'_>,
        _columns: &[crate::table_definition::managed_table::ManagedColumnDefinition],
        state: Option<&Self::DefinitionState>,
    ) -> Result<(), Status> {
        let Some(definition) = state else {
            return Ok(());
        };
        if phase == crate::capabilities::contracts::DefinitionPhase::ProfileCreated
            && !context.global
        {
            let settings = definition.settings.as_ref().ok_or_else(|| {
                crate::i18n::status_args(
                    tonic::Code::InvalidArgument,
                    "server-template-a42b46944d87",
                    &[("v0", format!("{}", context.profile_name))],
                )
            })?;
            super::settings::insert_initial_currencies(tx, context.schema_id, settings).await?;
        }
        Ok(())
    }

    async fn row_input(
        &self,
        _pool: &PgPool,
        input: &mut RowInput<'_, Self::RowOptions>,
    ) -> Result<(), Status> {
        if input.table.table_name
            == crate::modules::exchange_rates::CUSTOM_EXCHANGE_RATES_TABLE_NAME
        {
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

    fn storage_error(
        &self,
        error: &sqlx::Error,
        _state: Option<&Self::WriteState>,
    ) -> Option<Status> {
        super::duplicate_custom_rate_status(error)
    }
}
