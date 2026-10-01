use sqlx::{Postgres, Transaction};
use tonic::Status;

pub(crate) use super::accounting::BusinessDate;
pub(crate) use super::accounting_effects::EffectKind;
pub(crate) use super::configuration_model::RecognitionTrigger;
pub(crate) use super::model::RecordIdentity;
pub(crate) use super::snapshot_codec::money;

pub(crate) struct Settings {
    pub schema_id: i64,
    pub currency: String,
}

impl Settings {
    pub(crate) async fn load(
        connection: &mut sqlx::PgConnection,
        schema_id: i64,
    ) -> Result<Self, Status> {
        let settings = super::configuration::Settings::load(connection, schema_id).await?;
        Ok(Self {
            schema_id,
            currency: settings.currency,
        })
    }
}

pub(crate) async fn lock(tx: &mut Transaction<'_, Postgres>, schema_id: i64) -> Result<(), Status> {
    super::configuration::lock(tx, schema_id).await
}

pub(crate) fn fingerprint(value: &serde_json::Value) -> Result<String, Status> {
    super::snapshot::fingerprint(value)
}
