use super::{Channel, changed, connect, service, storage};
use crate::db::DatabaseContext;
use common::proto::kompress::einvoicing as api;
use digital_postman::Provider;
use tonic::Status;

pub(in crate::modules::einvoicing) struct Current {
    pub(super) schema: i64,
    pub(super) channel: Channel,
    profile: String,
}

impl Current {
    pub(in crate::modules::einvoicing) async fn load(
        db: &DatabaseContext,
        target: Option<&api::PostmanAccount>,
        capability: api::ProviderCapability,
    ) -> Result<Self, Status> {
        let target = target.ok_or_else(changed)?;
        let (schema, channel) =
            service::load_channel(db, &target.profile_name, &target.channel).await?;
        if channel.id != target.channel_id
            || !super::capabilities(channel.protocol).contains(&capability.into())
        {
            return Err(changed());
        }
        let current = Self {
            schema,
            channel,
            profile: target.profile_name.clone(),
        };
        current.ensure_current(db).await?;
        Ok(current)
    }

    async fn ensure_current(&self, db: &DatabaseContext) -> Result<(), Status> {
        let mut tx = db.begin().await.map_err(crate::error::database)?;
        storage::lock_receiver(&mut tx, self.schema, &self.channel).await?;
        storage::require_current(&mut tx, &self.channel).await
    }

    pub(in crate::modules::einvoicing) async fn provider<'a>(
        &'a self,
        db: &DatabaseContext,
    ) -> Result<(Provider<'a>, Option<bool>), Status> {
        let provider = connect(db, &self.profile, self.schema, &self.channel).await?;
        self.ensure_current(db).await?;
        Ok(provider)
    }
}
