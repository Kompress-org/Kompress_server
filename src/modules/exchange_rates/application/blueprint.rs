use crate::capabilities::contracts::BlueprintActionKind;
use super::settings::{ProfileRateConfiguration as RateSettings, load_configuration as load, restore_configuration as apply};
use sqlx::{Postgres, Transaction};
use tonic::Status;

use crate::capabilities::contracts::{BlueprintAction, BlueprintSettings, ProfileBlueprint};
use crate::capabilities::contracts::{
    BlueprintImportContext, BlueprintImportPhase, BlueprintPlanContext,
};

pub(crate) struct RateBlueprint;

fn decode(settings: &BlueprintSettings) -> Result<RateSettings, Status> {
    serde_json::from_value(serde_json::to_value(settings).map_err(|error| {
        crate::error::internal(format!("Failed to encode rate settings: {error}"))
    })?)
    .map_err(|error| Status::invalid_argument(format!("Invalid blueprint rate settings: {error}")))
}

impl ProfileBlueprint for RateBlueprint {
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
    ) -> Result<Vec<BlueprintAction>, Status> {
        let source = decode(settings)?;
        source.validate()?;
        if !source.foreign_currency_sources.is_empty() {
            let accounting = if let Some(id) = context.target_schema_id {
                sqlx::query_scalar::<_, Option<String>>("SELECT accounting_currency FROM schemas WHERE id = $1")
                    .bind(id).fetch_one(&mut **tx).await.map_err(crate::error::internal)?
            } else {
                context.profile_settings.get("accounting_currency").and_then(serde_json::Value::as_str).map(str::to_owned)
            };
            let accounting = super::CurrencyCode::from_stored_code(accounting.as_deref()
                .ok_or_else(|| Status::failed_precondition("Currency sources require an accounting currency"))?)
                .map_err(|error| Status::invalid_argument(error.to_string()))?;
            for binding in &source.foreign_currency_sources {
                let foreign = super::CurrencyCode::from_stored_code(&binding.currency)
                    .map_err(|error| Status::invalid_argument(error.to_string()))?;
                super::settings::prepare_currency_source(accounting, foreign, &binding.source)?;
            }
        }
        let Some(schema_id) = context.target_schema_id else {
            return Ok(plan_settings(&source, &RateSettings { enabled_rate_sources: vec![], foreign_currency_sources: vec![], foreign_currency_defaults: vec![] }));
        };
        let installed: bool = sqlx::query_scalar("SELECT to_regclass('profile_enabled_rate_sources') IS NOT NULL")
            .fetch_one(&mut **tx).await.map_err(internal("Failed to inspect rate storage"))?;
        let target = if installed { load(tx, schema_id).await? } else {
            RateSettings { enabled_rate_sources: vec![], foreign_currency_sources: vec![], foreign_currency_defaults: vec![] }
        };
        Ok(plan_settings(&source, &target))
    }

    async fn apply(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        phase: BlueprintImportPhase,
        context: &BlueprintImportContext<'_>,
        settings: &BlueprintSettings,
    ) -> Result<crate::capabilities::contracts::BlueprintApplyResult, Status> {
        if phase == BlueprintImportPhase::BeforeTables {
            apply(tx, context.target_schema_id, &decode(settings)?).await?;
        }
        if phase == BlueprintImportPhase::TablesCreated {
            for table in context.created_tables {
                if !table.global
                    && table.name == crate::modules::exchange_rates::CUSTOM_EXCHANGE_RATES_TABLE_NAME
                {
                    super::constrain_custom_rate_table(
                        tx,
                        context.target_profile_name,
                        context.table_id(table)?,
                    )
                    .await?;
                }
            }
        }
        Ok(crate::capabilities::contracts::BlueprintApplyResult::default())
    }
}

fn plan_settings(source: &RateSettings, target: &RateSettings) -> Vec<BlueprintAction> {
    let mut actions = Vec::new();
    for source_id in &source.enabled_rate_sources {
        if !target.enabled_rate_sources.contains(source_id) {
            actions.push(action(
                BlueprintActionKind::Add,
                format!("profile-rate-source/{source_id}"),
                "required by the blueprint profile",
            ));
        }
    }
    for item in &source.foreign_currency_sources {
        if !target.foreign_currency_sources.contains(item) {
            actions.push(action(
                BlueprintActionKind::Add,
                format!("profile-currency-source/{}/{}", item.currency, item.source),
                "required by the blueprint profile",
            ));
        }
    }
    for item in &source.foreign_currency_defaults {
        if let Some(existing) = target
            .foreign_currency_defaults
            .iter()
            .find(|candidate| candidate.currency == item.currency)
        {
            if existing != item {
                actions.push(action(
                    BlueprintActionKind::Conflict,
                    format!("profile-currency-default/{}", item.currency),
                    format!(
                        "source uses '{}', destination uses '{}'",
                        item.source, existing.source
                    ),
                ));
            }
        } else {
            actions.push(action(
                BlueprintActionKind::Add,
                format!("profile-currency-default/{}/{}", item.currency, item.source),
                "required by the blueprint profile",
            ));
        }
    }
    actions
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
    use super::*;
    use super::super::settings::CurrencySourceBinding as ForeignCurrencySource;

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
        assert!(plan_settings(&source, &source).is_empty());
        let mut target = settings();
        target.enabled_rate_sources.clear();
        target.foreign_currency_sources.clear();
        target.foreign_currency_defaults[0].source = "custom".into();
        let actions = plan_settings(&source, &target);
        assert_eq!(actions.len(), 3);
        assert_eq!(actions[0].resource, "profile-rate-source/ecb");
        assert_eq!(actions[1].resource, "profile-currency-source/USD/ecb");
        assert_eq!(actions[2].action, BlueprintActionKind::Conflict);
        assert_eq!(actions[2].resource, "profile-currency-default/USD");
        assert!(actions[2].detail.contains("custom"));
        target.foreign_currency_defaults.clear();
        let actions = plan_settings(&source, &target);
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
        source.foreign_currency_defaults.push(source.foreign_currency_defaults[0].clone());
        assert!(source.validate().is_err());
        let mut source = settings();
        source.enabled_rate_sources.clear();
        assert!(source.validate().is_err());
    }

}
