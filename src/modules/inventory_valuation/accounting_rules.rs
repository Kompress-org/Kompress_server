use serde::{Deserialize, Serialize};
use sqlx::{PgConnection, Postgres, Row, Transaction};
use tonic::Status;

use crate::capabilities::contracts::{RowContext, RowMutation, RowPhase};
use crate::modules::accounting::inventory::{
    InventoryAccountPair, validate_inventory_account_pair,
};

use super::accounting_effects::EffectKind;
use super::configuration::{self, Settings};
use super::configuration_model::RecognitionTrigger;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct Rule {
    pub id: i64,
    pub effect: EffectKind,
    pub binding_id: Option<i64>,
    pub asset: i64,
    pub offset: i64,
    pub trigger: RecognitionTrigger,
}

impl Rule {
    pub fn accounts(&self) -> InventoryAccountPair {
        InventoryAccountPair {
            asset: self.asset,
            offset: self.offset,
        }
    }

    pub fn fingerprint(&self) -> Result<String, Status> {
        super::snapshot::fingerprint(&serde_json::to_value(self).map_err(crate::error::internal)?)
    }

    pub async fn load(
        connection: &mut PgConnection,
        schema_id: i64,
        id: i64,
    ) -> Result<Self, Status> {
        let row = sqlx::query("SELECT effect, binding_id, asset_account_id, offset_account_id, recognition_trigger FROM inventory_accounting_rules WHERE schema_id = $1 AND id = $2 AND deleted = FALSE")
            .bind(schema_id).bind(id).fetch_optional(connection).await.map_err(crate::error::internal)?
            .ok_or_else(|| Status::failed_precondition("Inventory accounting rule no longer exists; refresh configuration"))?;
        Ok(Self {
            id,
            effect: EffectKind::parse(
                &row.try_get::<String, _>("effect")
                    .map_err(crate::error::internal)?,
            )?,
            binding_id: row.try_get("binding_id").map_err(crate::error::internal)?,
            asset: row
                .try_get("asset_account_id")
                .map_err(crate::error::internal)?,
            offset: row
                .try_get("offset_account_id")
                .map_err(crate::error::internal)?,
            trigger: RecognitionTrigger::parse(
                &row.try_get::<String, _>("recognition_trigger")
                    .map_err(crate::error::internal)?,
            )?,
        })
    }

    pub async fn select(
        connection: &mut PgConnection,
        schema_id: i64,
        effect: EffectKind,
        binding: Option<i64>,
    ) -> Result<Self, Status> {
        let ids: Vec<i64> = sqlx::query_scalar("SELECT id FROM inventory_accounting_rules WHERE schema_id = $1 AND effect = $2 AND binding_id IS NOT DISTINCT FROM $3 AND enabled = TRUE AND deleted = FALSE ORDER BY id")
            .bind(schema_id).bind(effect.storage()).bind(binding).fetch_all(&mut *connection).await.map_err(crate::error::internal)?;
        let [id] = ids.as_slice() else {
            return Err(Status::failed_precondition(format!(
                "Configure exactly one enabled accounting rule for inventory {} and its document workflow",
                effect.storage()
            )));
        };
        Self::load(connection, schema_id, *id).await
    }

    pub async fn validate(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        settings: &Settings,
    ) -> Result<(), Status> {
        validate_inventory_account_pair(
            tx,
            settings.schema_id,
            self.accounts(),
            &settings.currency,
        )
        .await?;
        if let Some(binding) = self.binding_id {
            let exists: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM inventory_bindings WHERE schema_id = $1 AND id = $2 AND deleted = FALSE)")
                .bind(settings.schema_id).bind(binding).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
            if !exists {
                return Err(Status::invalid_argument(
                    "Accounting rule binding does not belong to this inventory profile",
                ));
            }
        }
        Ok(())
    }
}

pub(super) async fn row(
    tx: &mut Transaction<'_, Postgres>,
    phase: RowPhase,
    context: &RowContext<'_, ()>,
) -> Result<(), Status> {
    let schema_id = context.table.schema_id;
    configuration::lock(tx, schema_id).await?;
    if phase == RowPhase::BeforeWrite && context.mutation != RowMutation::Delete {
        return Ok(());
    }
    let id = context
        .record_id
        .ok_or_else(|| Status::internal("Inventory accounting rule has no row identity"))?;
    let used: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM inventory_accounting_obligations WHERE schema_id = $1 AND rule_id = $2)")
        .bind(schema_id).bind(id).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    if context.mutation == RowMutation::Delete {
        if used {
            return Err(Status::failed_precondition(
                "Inventory accounting history retains this rule; disable it for new events instead of deleting it",
            ));
        }
        return Ok(());
    }
    if phase == RowPhase::BeforeWrite {
        return Ok(());
    }
    let actor = context.actor_id.ok_or_else(|| {
        Status::unauthenticated("Inventory accounting configuration requires an actor")
    })?;
    let settings = Settings::load(&mut **tx, schema_id).await?;
    let rule = Rule::load(&mut **tx, schema_id, id).await?;
    rule.validate(tx, &settings).await?;
    let (name, enabled): (String, bool) = sqlx::query_as(
        "SELECT name, enabled FROM inventory_accounting_rules WHERE schema_id = $1 AND id = $2",
    )
    .bind(schema_id)
    .bind(id)
    .fetch_one(&mut **tx)
    .await
    .map_err(crate::error::internal)?;
    if name.trim().is_empty() || name.len() > 2048 || name.chars().any(char::is_control) {
        return Err(Status::invalid_argument(
            "Enter a printable inventory accounting rule name of at most 2048 bytes",
        ));
    }
    if enabled
        && Rule::select(&mut **tx, schema_id, rule.effect, rule.binding_id)
            .await?
            .id
            != id
    {
        return Err(Status::failed_precondition(
            "Another inventory accounting rule owns this effect and workflow",
        ));
    }
    let fingerprint = rule.fingerprint()?;
    if used {
        let previous: Option<String> = sqlx::query_scalar("SELECT fingerprint FROM inventory_accounting_rule_revisions WHERE schema_id = $1 AND rule_id = $2 ORDER BY id DESC LIMIT 1")
            .bind(schema_id).bind(id).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
        if previous.as_deref() != Some(fingerprint.as_str()) {
            return Err(Status::failed_precondition(
                "Accepted accounting mappings are retained by inventory history; create a new rule for future events",
            ));
        }
    }
    sqlx::query("INSERT INTO inventory_accounting_rule_revisions (schema_id, rule_id, source_revision, fingerprint, snapshot, accepted_by) VALUES ($1, $2, $3, $4, $5, $6)")
        .bind(schema_id).bind(id).bind(context.revision).bind(fingerprint).bind(serde_json::to_value(rule).map_err(crate::error::internal)?).bind(actor)
        .execute(&mut **tx).await.map_err(crate::error::internal)?;
    Ok(())
}
