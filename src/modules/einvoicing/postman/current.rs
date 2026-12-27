use super::{Channel, changed, connect, provider_failed, routing, service, storage};
use crate::{auth::rbac, db::DatabaseContext, modules::xml};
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
            || !super::capabilities(channel.protocol).contains(&(capability as i32))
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

    pub(super) async fn credit(&self, db: &DatabaseContext) -> Result<digital_postman::AccountPage, Status> {
        let provider = super::connector(&self.channel)?;
        let (account, page) = provider.credit_profile(&self.channel.participant_id).await.map_err(provider_failed)?;
        super::verify_account(db, &self.profile, self.schema, &self.channel, account).await?;
        self.ensure_current(db).await?;
        Ok(page)
    }

    pub(in crate::modules::einvoicing) async fn authorize_reader(&self, db: &DatabaseContext, role: &str) -> Result<(), Status> {
        let mut connection = db.acquire().await.map_err(crate::error::internal)?;
        rbac::authorize_catalogue_read_on(&mut connection, role, self.channel.table_id).await
    }

    // Render the configured layout without checking, freezing or reserving a send.
    pub(in crate::modules::einvoicing) async fn issued(
        &self,
        db: &DatabaseContext,
        role: &str,
        id: i64,
    ) -> Result<String, Status> {
        let mut tx = db.begin().await.map_err(crate::error::database)?;
        storage::lock_receiver(&mut tx, self.schema, &self.channel).await?;
        rbac::authorize_catalogue_read_on(&mut tx, role, self.channel.table_id).await?;
        let (_, base) =
            xml::service::mapping_on(&mut tx, self.schema, &self.channel.mapping).await?;
        let (_, template) =
            service::select_layout(&mut tx, self.schema, &self.channel, id, base).await?;
        for scope in &template.scopes {
            rbac::authorize_catalogue_read_on(&mut tx, role, scope.table_id).await?;
            for (_, linked) in &scope.linked {
                rbac::authorize_catalogue_read_on(&mut tx, role, linked.id).await?;
            }
        }
        Ok(
            xml::service::export_template_on(&mut tx, self.schema, &template, id)
                .await?
                .xml,
        )
    }
}

pub(in crate::modules::einvoicing) async fn lookup(
    db: &DatabaseContext,
    role: &str,
    input: &api::LookupParticipantRequest,
) -> Result<api::Participant, Status> {
    use api::lookup_participant_request::Target;
    let current = Current::load(
        db,
        input.account.as_ref(),
        api::ProviderCapability::ParticipantLookup,
    )
    .await?;
    let id = match input.target.as_ref().ok_or_else(changed)? {
        Target::ParticipantId(id) => id.clone(),
        Target::IssuedRecord(id) => {
            let xml = current.issued(db, role, *id).await?;
            routing::participants(&xml::parse(&xml)?)
                .map_err(|_| {
                    crate::i18n::status(tonic::Code::InvalidArgument, "server-postman-addresses")
                })?
                .1
        }
    };
    let (provider, _) = current.provider(db).await?;
    let answer = provider.participant(&id).await.map_err(|error| {
        if error.http_status == 400 || error.kind == digital_postman::FailureKind::Configuration {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-postman-lookup-id")
        } else if error.kind == digital_postman::FailureKind::InvalidResponse {
            crate::i18n::status(tonic::Code::FailedPrecondition, "server-postman-invalid-response")
        } else if error.retryable && error.http_status != 429 {
            let mut error = error;
            error.message = crate::i18n::text_args("server-postman-lookup-unknown", &[("detail", error.message)]);
            super::super::provider_status(error)
        } else {
            provider_failed(error)
        }
    })?;
    let point = answer.access_point;
    Ok(api::Participant {
        peppol_id: answer.peppol_id,
        registered: answer.registered,
        receives_invoices: answer.receives_invoices,
        access_point: point.as_ref().and_then(|p| p.name.clone()),
        peppol_certificate: point.as_ref().and_then(|p| p.peppol_certificate.clone()),
        host: point.and_then(|p| p.host),
        name: answer.name,
        country: answer.country,
        registered_on: answer.registered_on.map(|day| day.to_string()),
        checked_at: answer.checked_at.to_string(),
    })
}
