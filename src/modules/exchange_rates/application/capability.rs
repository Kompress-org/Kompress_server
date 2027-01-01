use common::field_type::FieldType;
use crate::table_definition::models::TableDefinitionRequest;
use sqlx::{Postgres, Transaction};
use tonic::Status;

use crate::capabilities::contracts::{
    Capability, RowContext, RowInput, RowMutation, RowPhase, TableGroup,
};
use crate::column_types::exchange_rate;
use crate::column_types::registry::ColumnTypeSpec;
use crate::column_types::storage::Storage;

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

    fn column_types(&self) -> &'static [ColumnTypeSpec] {
        super::currency_sources::COLUMN_TYPES
    }

    fn expand_column(
        &self,
        column: &crate::table_definition::models::ColumnDeclaration,
        context: &mut crate::capabilities::contracts::ExpansionContext<'_>,
    ) -> Result<Option<Vec<crate::table_definition::models::ExpandedColumn>>, Status> {
        exchange_rate::expand(column, context)
    }

    fn uses_definition(&self, request: &crate::table_definition::models::TableDefinitionRequest) -> bool {
        request.columns.iter().any(|column| {
            column.exchange_rate.is_some()
                || self
                    .column_types()
                    .iter()
                    .any(|spec| spec.describes(&column.field_type))
        })
    }

    fn storage_type(&self, field_type: &FieldType) -> Option<Storage> {
        super::currency_sources::storage_type(field_type)
    }

    fn validation_type(&self, field_type: &FieldType) -> Option<Storage> {
        super::currency_sources::storage_type(field_type)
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

    async fn enabled(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        _context: crate::capabilities::contracts::ModuleContext<'_>,
    ) -> Result<(), Status> {
        super::settings::request_rates(&mut **tx).await
    }

    async fn bootstrap(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: crate::capabilities::contracts::ModuleContext<'_>,
    ) -> Result<(), Status> {
        self.activate(tx, context).await
    }

    async fn validate_deactivation(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: crate::capabilities::contracts::ModuleContext<'_>,
    ) -> Result<(), Status> {
        let used = sqlx::query_scalar!(
            r#"SELECT EXISTS (SELECT 1 FROM table_definition_columns c
               JOIN table_definitions t ON t.id = c.table_definition_id
               WHERE t.schema_id = $1 AND c.generated_role = $2) AS "used!""#,
            context.schema_id, crate::table_definition::models::companion_role::EXCHANGE_RATE,
        ).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
        if used {
            return Err(crate::i18n::status_args(tonic::Code::FailedPrecondition, "server-template-de9e7412d863",
                &[("v0", self.id().into()), ("v1", context.profile_name.into())]));
        }
        Ok(())
    }

    fn row_write_tables(&self) -> &'static [&'static str] {
        &[
            super::CUSTOM_EXCHANGE_RATES_TABLE_NAME,
            super::currency_sources::TABLE,
        ]
    }

    fn system_tables(&self) -> &'static [crate::capabilities::contracts::SystemTablePolicy] {
        super::storage::SYSTEM_TABLES
    }

    fn id(&self) -> &'static str {
        "exchange_rates"
    }

    fn table_group(&self) -> TableGroup {
        TableGroup::new(
            self.id(),
            "Exchange rates",
            &[("sk", "Výmenné kurzy"), ("cs", "Směnné kurzy"), ("hu", "Árfolyamok")],
        )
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
        request: &TableDefinitionRequest,
    ) -> Result<(), Status> {
        if reserved(&request.table_name) {
            return Err(crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-3e8c0d6a71f4",
                &[("v0", common::alias::canonical_table_name(&request.table_name))],
            ));
        }
        Ok(())
    }

    fn validate_table_rename(&self, new_name: &str) -> Result<(), Status> {
        if reserved(new_name) {
            return Err(crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-a5d27b9e0c13",
                &[("v0", common::alias::canonical_table_name(new_name))],
            ));
        }
        Ok(())
    }

    async fn column_restrictions(
        &self,
        connection: &mut sqlx::PgConnection,
        table_definition_id: i64,
    ) -> Result<Vec<(i64, crate::capabilities::contracts::ColumnRestrictions)>, Status> {
        use crate::table_definition::models::companion_role::{EXCHANGE_RATE, EXCHANGE_RATE_DATE};
        let bindings = sqlx::query!(
            r#"SELECT parent.id, child.generated_role AS "role!"
               FROM table_definition_columns child
               JOIN table_definition_columns parent ON parent.table_definition_id = child.table_definition_id
                 AND parent.physical_name = child.generated_from_physical_column
               WHERE child.table_definition_id = $1 AND child.generated_role IN ($2, $3)"#,
            table_definition_id, EXCHANGE_RATE, EXCHANGE_RATE_DATE,
        ).fetch_all(&mut *connection).await.map_err(crate::error::internal)?;
        let columns = sqlx::query!(
            r#"SELECT column_definition.id, column_definition.physical_name
                   FROM table_definition_columns column_definition
                   JOIN table_definitions definition
                     ON definition.id = column_definition.table_definition_id
                   WHERE definition.id = $1
                     AND definition.table_name = $2"#,
            table_definition_id,
            crate::modules::exchange_rates::CUSTOM_EXCHANGE_RATES_TABLE_NAME,
        )
        .fetch_all(connection)
        .await
        .map_err(|error| {
            crate::error::internal(format!(
                "Exchange-rate column restrictions lookup failed: {error}"
            ))
        })?;
        Ok(columns
            .into_iter()
            .map(|row| {
                let name = row.physical_name;
                (
                    row.id,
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
                        .then_some("Core custom_rates columns cannot be renamed"),
                        remove_error: None,
                        manual_index: Default::default(),
                    },
                )
            })
            .chain(bindings.into_iter().map(|binding| (binding.id, crate::capabilities::contracts::ColumnRestrictions {
                required: binding.role == EXCHANGE_RATE_DATE,
                remove_error: Some("server-exchange-rate-definition"),
                ..Default::default()
            })))
            .collect())
    }

    fn prepare_definition(
        &self,
        request: &mut TableDefinitionRequest,
        global: bool,
    ) -> Result<Option<Self::DefinitionState>, Status> {
        let mut rates = request.columns.iter().filter(|column| column.field_type == exchange_rate::KIND);
        if rates.next().is_some() && (global || rates.next().is_some()) {
            return Err(exchange_rate::invalid_definition());
        }
        if reserved(&request.table_name) {
            return Err(crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-3e8c0d6a71f4",
                &[("v0", common::alias::canonical_table_name(&request.table_name))],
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
        _connection: &mut sqlx::PgConnection,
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

    async fn row(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: RowPhase,
        context: &RowContext<'_, Self::RowOptions>,
    ) -> Result<Option<Self::WriteOutput>, Status> {
        super::currency_sources::row(tx, phase, context).await?;
        Ok(None)
    }

    async fn prepare_write(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        input: &mut RowInput<'_, Self::RowOptions>,
    ) -> Result<Option<Self::WriteState>, Status> {
        super::currency_sources::prepare_write(tx, input).await?;
        Ok(None)
    }

    fn storage_error(
        &self,
        error: &sqlx::Error,
        _state: Option<&Self::WriteState>,
    ) -> Option<Status> {
        super::duplicate_custom_rate_status(error)
            .or_else(|| super::currency_sources::storage_error(error))
    }
}

fn reserved(table_name: &str) -> bool {
    use crate::capabilities::runtime::table_catalog;
    use crate::catalog::module_tables::reservation::Reservation;

    let canonical = common::alias::canonical_table_name(table_name);
    table_catalog::installed().reservation(ExchangeRatesCapability.id(), &canonical) == Reservation::ByModule
}
