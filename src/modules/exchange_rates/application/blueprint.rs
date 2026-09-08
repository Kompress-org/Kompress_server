use serde::{Deserialize, Serialize};
use sqlx::{Postgres, Transaction};
use tonic::Status;

use crate::capabilities::contracts::{BlueprintAction, BlueprintSettings, ProfileBlueprint};
use crate::capabilities::contracts::{
    BlueprintImportContext, BlueprintImportPhase, BlueprintPlanContext,
};

pub(crate) struct RateBlueprint;

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct RateSettings {
    enabled_rate_sources: Vec<String>,
    foreign_currency_sources: Vec<ForeignCurrencySource>,
    foreign_currency_defaults: Vec<ForeignCurrencySource>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Ord, PartialOrd, Serialize)]
#[serde(deny_unknown_fields)]
struct ForeignCurrencySource {
    currency: String,
    source: String,
}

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
        decode(settings).map(|_| ())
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
        let Some(schema_id) = context.target_schema_id else {
            return Ok(Vec::new());
        };
        let source = decode(settings)?;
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

async fn load(tx: &mut Transaction<'_, Postgres>, schema_id: i64) -> Result<RateSettings, Status> {
    let mut enabled_rate_sources = sqlx::query_scalar(
        "SELECT source_id
        FROM profile_enabled_rate_sources
        WHERE schema_id = $1
        ORDER BY source_id",
    )
    .bind(schema_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(internal("Failed to load profile rate sources"))?;
    enabled_rate_sources.sort();
    let mut foreign_currency_sources = sqlx::query_as::<_, (String, String)>(
        "SELECT foreign_currency, source_id
        FROM profile_foreign_currency_sources
        WHERE schema_id = $1
        ORDER BY foreign_currency, source_id",
    )
    .bind(schema_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(internal("Failed to load foreign-currency sources"))?
    .into_iter()
    .map(|row| ForeignCurrencySource {
        currency: row.0,
        source: row.1,
    })
    .collect::<Vec<_>>();
    foreign_currency_sources.sort();
    let mut foreign_currency_defaults = sqlx::query_as::<_, (String, String)>(
        r#"SELECT DISTINCT ON (foreign_currency) foreign_currency, source_id
           FROM profile_foreign_currency_source_defaults
           WHERE schema_id = $1
           ORDER BY foreign_currency, id DESC"#,
    )
    .bind(schema_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(internal("Failed to load foreign-currency defaults"))?
    .into_iter()
    .map(|row| ForeignCurrencySource {
        currency: row.0,
        source: row.1,
    })
    .collect::<Vec<_>>();
    foreign_currency_defaults.sort();
    Ok(RateSettings {
        enabled_rate_sources,
        foreign_currency_sources,
        foreign_currency_defaults,
    })
}

fn plan_settings(source: &RateSettings, target: &RateSettings) -> Vec<BlueprintAction> {
    let mut actions = Vec::new();
    for source_id in &source.enabled_rate_sources {
        if !target.enabled_rate_sources.contains(source_id) {
            actions.push(action(
                "add",
                format!("profile-rate-source/{source_id}"),
                "required by the blueprint profile",
            ));
        }
    }
    for item in &source.foreign_currency_sources {
        if !target.foreign_currency_sources.contains(item) {
            actions.push(action(
                "add",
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
                    "conflict",
                    format!("profile-currency-default/{}", item.currency),
                    format!(
                        "source uses '{}', destination uses '{}'",
                        item.source, existing.source
                    ),
                ));
            }
        } else {
            actions.push(action(
                "add",
                format!("profile-currency-default/{}/{}", item.currency, item.source),
                "required by the blueprint profile",
            ));
        }
    }
    actions
}

async fn apply(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    profile: &RateSettings,
) -> Result<(), Status> {
    for source in &profile.enabled_rate_sources {
        sqlx::query(
            "INSERT INTO profile_enabled_rate_sources (schema_id, source_id)
            VALUES ($1, $2)
            ON CONFLICT DO NOTHING",
        )
        .bind(schema_id)
        .bind(source)
        .execute(&mut **tx)
        .await
        .map_err(internal("Failed to add imported rate source"))?;
    }
    for source in &profile.foreign_currency_sources {
        sqlx::query(
            "INSERT INTO profile_foreign_currency_sources (schema_id, foreign_currency, source_id)
            VALUES ($1, $2, $3)
            ON CONFLICT DO NOTHING",
        )
        .bind(schema_id)
        .bind(&source.currency)
        .bind(&source.source)
        .execute(&mut **tx)
        .await
        .map_err(internal("Failed to add imported foreign-currency source"))?;
    }
    for source in &profile.foreign_currency_defaults {
        let exists = sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (
                SELECT 1
                FROM profile_foreign_currency_source_defaults
                WHERE schema_id = $1
                  AND foreign_currency = $2
            )",
        )
        .bind(schema_id)
        .bind(&source.currency)
        .fetch_one(&mut **tx)
        .await
        .map_err(internal("Failed to inspect imported currency default"))?;
        if !exists {
            sqlx::query(
                "INSERT INTO profile_foreign_currency_source_defaults (schema_id, foreign_currency, source_id)
                VALUES ($1, $2, $3)",
            ).bind(schema_id).bind(&source.currency).bind(&source.source).execute(&mut **tx).await
                .map_err(internal("Failed to add imported currency default"))?;
        }
    }
    Ok(())
}

fn action(
    action: impl Into<String>,
    resource: impl Into<String>,
    detail: impl Into<String>,
) -> BlueprintAction {
    BlueprintAction {
        action: action.into(),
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
        assert_eq!(actions[2].action, "conflict");
        assert_eq!(actions[2].resource, "profile-currency-default/USD");
        assert!(actions[2].detail.contains("custom"));
        target.foreign_currency_defaults.clear();
        let actions = plan_settings(&source, &target);
        assert_eq!(actions[2].action, "add");
        assert_eq!(actions[2].resource, "profile-currency-default/USD/ecb");
    }
}
