use super::settings::{
    CurrencySourceBinding, ProfileRateConfiguration as RateSettings, load_configuration as load,
};
use crate::capabilities::contracts::BlueprintActionKind;
use sqlx::{Postgres, Transaction};
use tonic::Status;

use crate::capabilities::contracts::{
    BlueprintAction, BlueprintApplyResult, BlueprintOperation, BlueprintSettings, BlueprintStep,
    ProfileBlueprint,
};
use crate::capabilities::contracts::{
    BlueprintImportContext, BlueprintImportPhase, BlueprintPlanContext,
};

pub(crate) struct RateBlueprint;

fn decode(settings: &BlueprintSettings) -> Result<RateSettings, Status> {
    serde_json::from_value(serde_json::to_value(settings).map_err(|error| {
        crate::error::internal(format!("Failed to encode rate settings: {error}"))
    })?)
    .map_err(|error| {
        crate::i18n::status_args(
            tonic::Code::InvalidArgument,
            "server-template-3df16302bdbb",
            &[("detail0", format!("{}", error))],
        )
    })
}

impl ProfileBlueprint for RateBlueprint {
    type ImportOperation = RateOperation;
    fn fields(&self) -> &'static [&'static str] {
        &[
            "enabled_rate_sources",
            "foreign_currency_sources",
            "foreign_currency_defaults",
        ]
    }

    fn validate(&self, settings: &BlueprintSettings) -> Result<(), Status> {
        decode(settings)?.validate()
    }

    async fn export(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        schema_id: i64,
        _table_ids: &[i64],
    ) -> Result<BlueprintSettings, Status> {
        let value = serde_json::to_value(load(tx, schema_id).await?).map_err(|error| {
            crate::error::internal(format!("Failed to encode rate settings: {error}"))
        })?;
        serde_json::from_value(value).map_err(|error| {
            crate::error::internal(format!("Failed to encode rate settings: {error}"))
        })
    }

    async fn plan(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: &BlueprintPlanContext<'_>,
        settings: &BlueprintSettings,
    ) -> Result<Vec<BlueprintStep<RateOperation>>, Status> {
        let source = decode(settings)?;
        source.validate()?;
        let mut accounting_code = String::new();
        if !source.foreign_currency_sources.is_empty() {
            let accounting =
                super::CurrencyCode::from_iso(context.accounting_currency.ok_or_else(|| {
                    crate::i18n::status(tonic::Code::FailedPrecondition, "server-7638d49e15e8")
                })?);
            accounting_code = accounting.code().to_owned();
            for binding in &source.foreign_currency_sources {
                let foreign = super::CurrencyCode::from_stored_code(&binding.currency)
                    .map_err(|error| Status::invalid_argument(error.to_string()))?;
                super::settings::prepare_currency_source(accounting, foreign, &binding.source)?;
            }
        }
        let target = if let Some(schema_id) = context.target_schema_id {
            let installed: bool = sqlx::query_scalar(
                "SELECT to_regclass('profile_enabled_rate_sources') IS NOT NULL",
            )
            .fetch_one(&mut **tx)
            .await
            .map_err(internal("Failed to inspect rate storage"))?;
            if installed {
                load(tx, schema_id).await?
            } else {
                empty_settings()
            }
        } else {
            empty_settings()
        };
        let operations = plan_settings(&source, &target, &accounting_code);
        Ok(operations)
    }
}

fn empty_settings() -> RateSettings {
    RateSettings {
        enabled_rate_sources: vec![],
        foreign_currency_sources: vec![],
        foreign_currency_defaults: vec![],
    }
}

#[derive(serde::Serialize)]
pub(crate) enum RateOperation {
    EnableSource {
        source: String,
    },
    EnsureCurrency {
        accounting: String,
        binding: CurrencySourceBinding,
        existing: bool,
    },
    SelectDefault {
        binding: CurrencySourceBinding,
    },
}

impl BlueprintOperation for RateOperation {
    fn phase(&self) -> BlueprintImportPhase {
        BlueprintImportPhase::BeforeTables
    }

    fn action(&self) -> BlueprintAction {
        match self {
            Self::EnableSource { source } => action(
                BlueprintActionKind::Add,
                format!("profile-rate-source/{source}"),
                "required by the blueprint profile",
            ),
            Self::EnsureCurrency {
                binding, existing, ..
            } => action(
                if *existing {
                    BlueprintActionKind::Reuse
                } else {
                    BlueprintActionKind::Add
                },
                format!(
                    "profile-currency-source/{}/{}",
                    binding.currency, binding.source
                ),
                "ensure currency source and request rate coverage",
            ),
            Self::SelectDefault { binding } => action(
                BlueprintActionKind::Add,
                format!(
                    "profile-currency-default/{}/{}",
                    binding.currency, binding.source
                ),
                "required by the blueprint profile",
            ),
        }
    }

    async fn execute(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        context: &BlueprintImportContext<'_>,
    ) -> Result<BlueprintApplyResult, Status> {
        use super::settings::{
            DefaultSourcePolicy, enable_source, ensure_currency_source, prepare_currency_source,
            select_currency_default,
        };
        let currency = |code: &str| {
            super::CurrencyCode::from_stored_code(code)
                .map_err(|error| Status::invalid_argument(error.to_string()))
        };
        match self {
            Self::EnableSource { source } => {
                enable_source(&mut **tx, context.target_schema_id, source).await?
            }
            Self::EnsureCurrency {
                accounting,
                binding,
                ..
            } => {
                let prepared = prepare_currency_source(
                    currency(accounting)?,
                    currency(&binding.currency)?,
                    &binding.source,
                )?;
                ensure_currency_source(&mut **tx, context.target_schema_id, &prepared).await?;
            }
            Self::SelectDefault { binding } => {
                select_currency_default(
                    &mut **tx,
                    context.target_schema_id,
                    currency(&binding.currency)?,
                    &binding.source,
                    DefaultSourcePolicy::RequireSameOrMissing,
                )
                .await?
            }
        }
        Ok(BlueprintApplyResult::default())
    }
}

fn plan_settings(
    source: &RateSettings,
    target: &RateSettings,
    accounting: &str,
) -> Vec<BlueprintStep<RateOperation>> {
    let mut operations = Vec::new();
    for source_id in &source.enabled_rate_sources {
        if !target.enabled_rate_sources.contains(source_id) {
            operations.push(BlueprintStep::Execute(RateOperation::EnableSource {
                source: source_id.clone(),
            }));
        }
    }
    for binding in &source.foreign_currency_sources {
        operations.push(BlueprintStep::Execute(RateOperation::EnsureCurrency {
            accounting: accounting.into(),
            binding: binding.clone(),
            existing: target.foreign_currency_sources.contains(binding),
        }));
    }
    for binding in &source.foreign_currency_defaults {
        if let Some(existing) = target
            .foreign_currency_defaults
            .iter()
            .find(|candidate| candidate.currency == binding.currency)
        {
            if existing != binding {
                operations.push(BlueprintStep::Conflict {
                    resource: format!("profile-currency-default/{}", binding.currency),
                    detail: crate::i18n::text_args(
                        "server-detail-3074fd6e2e3c",
                        &[
                            ("v0", format!("{}", binding.source)),
                            ("v1", format!("{}", existing.source)),
                        ],
                    ),
                });
            }
        } else {
            operations.push(BlueprintStep::Execute(RateOperation::SelectDefault {
                binding: binding.clone(),
            }));
        }
    }
    operations
}

fn action(
    action: BlueprintActionKind,
    resource: impl Into<String>,
    detail: impl Into<String>,
) -> BlueprintAction {
    BlueprintAction {
        action,
        resource: resource.into(),
        detail: detail.into(),
    }
}

fn internal(prefix: &'static str) -> impl FnOnce(sqlx::Error) -> Status {
    move |error| crate::error::internal(format!("{prefix}: {error}"))
}

#[cfg(test)]
mod tests {
    use super::super::settings::CurrencySourceBinding as ForeignCurrencySource;
    use super::*;

    fn settings() -> RateSettings {
        RateSettings {
            enabled_rate_sources: vec!["ecb".into()],
            foreign_currency_sources: vec![ForeignCurrencySource {
                currency: "USD".into(),
                source: "ecb".into(),
            }],
            foreign_currency_defaults: vec![ForeignCurrencySource {
                currency: "USD".into(),
                source: "ecb".into(),
            }],
        }
    }

    #[test]
    fn planned_rate_operations_own_their_configuration() {
        let mut source = settings();
        let operations = plan_settings(&source, &empty_settings(), "EUR");
        source.foreign_currency_sources[0].currency = "GBP".into();
        source.foreign_currency_defaults.clear();
        assert!(
            matches!(&operations[1], BlueprintStep::Execute(RateOperation::EnsureCurrency { accounting, binding, .. })
            if accounting == "EUR" && binding.currency == "USD")
        );
        assert!(
            matches!(&operations[2], BlueprintStep::Execute(RateOperation::SelectDefault { binding }) if binding.currency == "USD")
        );
        for operation in operations {
            if let BlueprintStep::Execute(operation) = operation {
                assert!(operation.phase() == BlueprintImportPhase::BeforeTables);
            }
        }
    }

    #[test]
    fn rate_contract_requires_all_fields_and_rejects_unknown_nested_fields() {
        let valid: BlueprintSettings =
            serde_json::from_value(serde_json::to_value(settings()).unwrap()).unwrap();
        assert!(decode(&valid).is_ok());
        let mut missing = valid.clone();
        missing.remove("enabled_rate_sources");
        assert!(decode(&missing).is_err());
        let mut malformed = valid;
        malformed.get_mut("foreign_currency_sources").unwrap()[0]["extra"] = true.into();
        assert!(decode(&malformed).is_err());
    }

    #[test]
    fn planning_preserves_existing_defaults_and_reports_missing_settings() {
        let source = settings();
        assert!(matches!(
            plan_settings(&source, &source, "EUR").as_slice(),
            [BlueprintStep::Execute(RateOperation::EnsureCurrency {
                existing: true,
                ..
            })]
        ));
        let mut target = settings();
        target.enabled_rate_sources.clear();
        target.foreign_currency_sources.clear();
        target.foreign_currency_defaults[0].source = "custom".into();
        let operations = plan_settings(&source, &target, "EUR");
        let actions = operations
            .iter()
            .map(BlueprintStep::action)
            .collect::<Vec<_>>();
        assert_eq!(actions.len(), 3);
        assert_eq!(actions[0].resource, "profile-rate-source/ecb");
        assert_eq!(actions[1].resource, "profile-currency-source/USD/ecb");
        assert_eq!(actions[2].action, BlueprintActionKind::Conflict);
        assert_eq!(actions[2].resource, "profile-currency-default/USD");
        assert!(actions[2].detail.contains("custom"));
        target.foreign_currency_defaults.clear();
        let operations = plan_settings(&source, &target, "EUR");
        let actions = operations
            .iter()
            .map(BlueprintStep::action)
            .collect::<Vec<_>>();
        assert_eq!(actions[2].action, BlueprintActionKind::Add);
        assert_eq!(actions[2].resource, "profile-currency-default/USD/ecb");
    }
    #[test]
    fn rate_configuration_rejects_dangling_and_repeated_defaults() {
        let mut source = settings();
        assert!(source.validate().is_ok());
        source.foreign_currency_sources.clear();
        assert!(source.validate().is_err());
        let mut source = settings();
        source
            .foreign_currency_defaults
            .push(source.foreign_currency_defaults[0].clone());
        assert!(source.validate().is_err());
        let mut source = settings();
        source.enabled_rate_sources.clear();
        assert!(source.validate().is_err());
    }
}
