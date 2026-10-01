use serde::{Deserialize, Serialize};
use sqlx::{PgConnection, Postgres, Row, Transaction};
use tonic::Status;

use super::inventory::validate_account;
use crate::capabilities::contracts::{RowContext, RowMutation, RowPhase};

use crate::modules::inventory_valuation::integration::{
    EffectKind, RecognitionTrigger, Settings, fingerprint, lock,
};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct Rule {
    pub id: i64,
    pub effect: EffectKind,
    pub binding_id: Option<i64>,
    pub asset: i64,
    pub offset: i64,
    pub trigger: RecognitionTrigger,
}

impl Rule {
    pub fn fingerprint(&self) -> Result<String, Status> {
        fingerprint(&serde_json::to_value(self).map_err(crate::error::internal)?)
    }

    pub async fn load(
        connection: &mut PgConnection,
        schema_id: i64,
        id: i64,
    ) -> Result<Self, Status> {
        let row = sqlx::query("SELECT effect, binding_id, asset_account_id, offset_account_id, recognition_trigger FROM inventory_accounting_rules WHERE schema_id = $1 AND id = $2 AND deleted = FALSE")
            .bind(schema_id).bind(id).fetch_optional(connection).await.map_err(crate::error::internal)?
            .ok_or_else(|| crate::i18n::status(tonic::Code::FailedPrecondition, "server-625f7faf522c"))?;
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
            return Err(crate::i18n::status_args(
                tonic::Code::FailedPrecondition,
                "server-template-49b0b82ae7d3",
                &[("v0", format!("{}", effect.storage()))],
            ));
        };
        Self::load(connection, schema_id, *id).await
    }

    pub async fn validate(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        settings: &Settings,
    ) -> Result<(), Status> {
        if self.asset <= 0 || self.offset <= 0 || self.asset == self.offset {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-16dcd2471c05",
            ));
        }
        for account in [self.asset, self.offset] {
            validate_account(tx, settings.schema_id, account, &settings.currency).await?;
        }
        if let Some(binding) = self.binding_id {
            let exists: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM inventory_bindings WHERE schema_id = $1 AND id = $2 AND deleted = FALSE)")
                .bind(settings.schema_id).bind(binding).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
            if !exists {
                return Err(crate::i18n::status(
                    tonic::Code::InvalidArgument,
                    "server-867a28685cbe",
                ));
            }
        }
        Ok(())
    }
}

pub(super) async fn row<O>(
    tx: &mut Transaction<'_, Postgres>,
    phase: RowPhase,
    context: &RowContext<'_, O>,
) -> Result<(), Status> {
    let schema_id = context.table.schema_id;
    lock(tx, schema_id).await?;
    if phase == RowPhase::BeforeWrite && context.mutation != RowMutation::Delete {
        return Ok(());
    }
    let id = context
        .record_id
        .ok_or_else(|| crate::i18n::status(tonic::Code::Internal, "server-209b935c3975"))?;
    let used: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM inventory_accounting_obligations WHERE schema_id = $1 AND rule_id = $2)")
        .bind(schema_id).bind(id).fetch_one(&mut **tx).await.map_err(crate::error::internal)?;
    if context.mutation == RowMutation::Delete {
        if used {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-7d233cad9159",
            ));
        }
        return Ok(());
    }
    if phase == RowPhase::BeforeWrite {
        return Ok(());
    }
    let actor = context
        .actor_id
        .ok_or_else(|| crate::i18n::status(tonic::Code::Unauthenticated, "server-e0104d5128ea"))?;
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
        return Err(crate::i18n::status(
            tonic::Code::InvalidArgument,
            "server-3bb207b629b2",
        ));
    }
    if enabled
        && Rule::select(&mut **tx, schema_id, rule.effect, rule.binding_id)
            .await?
            .id
            != id
    {
        return Err(crate::i18n::status(
            tonic::Code::FailedPrecondition,
            "server-243ebcf5ae9e",
        ));
    }
    let fingerprint = rule.fingerprint()?;
    if used {
        let previous: Option<String> = sqlx::query_scalar("SELECT fingerprint FROM inventory_accounting_rule_revisions WHERE schema_id = $1 AND rule_id = $2 ORDER BY id DESC LIMIT 1")
            .bind(schema_id).bind(id).fetch_optional(&mut **tx).await.map_err(crate::error::internal)?;
        if previous.as_deref() != Some(fingerprint.as_str()) {
            return Err(crate::i18n::status(
                tonic::Code::FailedPrecondition,
                "server-565042d729c6",
            ));
        }
    }
    sqlx::query("INSERT INTO inventory_accounting_rule_revisions (schema_id, rule_id, source_revision, fingerprint, snapshot, accepted_by) VALUES ($1, $2, $3, $4, $5, $6)")
        .bind(schema_id).bind(id).bind(context.revision).bind(fingerprint).bind(serde_json::to_value(rule).map_err(crate::error::internal)?).bind(actor)
        .execute(&mut **tx).await.map_err(crate::error::internal)?;
    Ok(())
}
