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
            || !super::provider_capabilities(channel.protocol).contains(&capability)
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

    // Render the configured layout without checking, freezing or reserving a send.
    #[cfg(test)]
    pub(in crate::modules::einvoicing) async fn issued(
        &self,
        db: &DatabaseContext,
        role: &str,
        id: i64,
    ) -> Result<String, Status> {
        use crate::{auth::rbac, modules::xml};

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
            super::super::prepared::export(&mut tx, self.schema, &template, id, Some(role))
                .await?
                .xml,
        )
    }
}

#[cfg(test)]
pub(in crate::modules::einvoicing) async fn lookup(
    db: &DatabaseContext,
    input: &api::LookupParticipantRequest,
) -> Result<api::Participant, Status> {
    use super::{problem::Problem, provider_failed};

    let current = Current::load(
        db,
        input.account.as_ref(),
        api::ProviderCapability::ParticipantLookup,
    )
    .await?;
    // The screen asks by itself. That the account could not ask is a result, not a failure.
    let unknown = |problem: Problem| api::Participant {
        peppol_id: input.participant_id.clone(), problem: Some(problem.to_proto()), ..Default::default()
    };
    let provider = match current.provider(db).await {
        Ok((provider, _)) => provider,
        Err(error) => return Problem::in_status(&error).map(unknown).ok_or(error),
    };
    let answer = provider.participant(&input.participant_id).await;
    if let Some(problem) = answer.as_ref().err().and_then(Problem::of) {
        return Ok(unknown(problem));
    }
    let answer = answer.map_err(|error| {
        if error.http_status == 400 || error.kind == digital_postman::FailureKind::Configuration {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-postman-lookup-id")
        } else if error.kind == digital_postman::FailureKind::InvalidResponse {
            crate::i18n::status(tonic::Code::FailedPrecondition, "server-postman-invalid-response")
        } else {
            provider_failed(error)
        }
    })?;
    let point = answer.access_point;
    // iPoštár says no to every customer outside the Slovak scheme, also to those
    // whose own register lists them for invoices. Only its yes can be relied on.
    let slovak = answer.peppol_id.starts_with("0245:");
    let known = |found: Option<bool>| found.filter(|&found| found || slovak);
    Ok(api::Participant {
        peppol_id: answer.peppol_id,
        registered: known(answer.registered),
        receives_invoices: known(answer.receives_invoices),
        access_point: point.as_ref().and_then(|p| p.name.clone()),
        peppol_certificate: point.as_ref().and_then(|p| p.peppol_certificate.clone()),
        host: point.and_then(|p| p.host),
        name: answer.name,
        country: answer.country,
        registered_on: answer.registered_on.map(|day| day.to_string()),
        checked_at: answer.checked_at.to_string(),
        problem: None,
    })
}
