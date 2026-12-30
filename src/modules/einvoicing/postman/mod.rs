//! The server owns channel identity, grants, checkpoints and submissions.
//! The provider owns wire formats and remote operations.

use common::proto::kompress::einvoicing as api;
use digital_postman::{IPOSTAR_ENDPOINT, Kind, Provider};
use tonic::{Code, Status};

use super::protocol::Protocol;
use super::storage::{self, Channel};
use super::{provider_failed, service};
use crate::db::DatabaseContext;

pub(super) mod account;
pub(super) mod current;
pub(super) mod inbox;
pub(super) mod problem;
pub(super) mod routing;
pub(super) mod pdf;
#[cfg(test)]
pub(super) mod sandbox;
mod tracking;
pub(crate) use tracking::poll::spawn_tracking;
pub(super) use tracking::poll::Backoff;

#[cfg(test)]
pub(super) use tracking::{apply_test_transfer, initial, poll::poll, record, sync};
pub(super) use tracking::{Asked, Summary, decode, evidence, verify_submission};

pub(super) fn outgoing_disabled() -> Status {
    crate::i18n::status(Code::FailedPrecondition, "server-postman-unsupported")
}

/// Advertise only operations available through this server.
pub(super) fn capabilities(protocol: Protocol) -> Vec<i32> {
    use api::ProviderCapability::*;
    provider_capabilities(protocol).into_iter()
        .filter(|operation| !matches!(operation, Send | Validate | ParticipantLookup | SandboxInbox))
        .map(i32::from).collect()
}

fn provider_capabilities(protocol: Protocol) -> Vec<api::ProviderCapability> {
    use api::ProviderCapability::*;
    let capabilities = protocol.postman().capabilities();
    let mut supported = vec![Send, Receive, Validate];
    if capabilities.participant_lookup {
        supported.push(ParticipantLookup);
    }
    if capabilities.sandbox_inbox {
        supported.push(SandboxInbox);
    }
    if capabilities.credit {
        supported.push(Credit);
    }
    if capabilities.received_envelope {
        supported.push(ReceivedEnvelope);
    }
    if capabilities.download_history {
        supported.push(DownloadHistory);
    }
    if capabilities.pdf {
        supported.push(Pdf);
    }
    if capabilities.invoice_warnings {
        supported.push(InvoiceWarnings);
    }
    if capabilities.outgoing_status {
        supported.push(Track);
    }
    if capabilities.invoice_answers {
        supported.push(InvoiceAnswers);
    }
    if capabilities.evidence {
        supported.extend([Evidence, Receipt]);
    }
    supported
}

pub(super) fn endpoint(protocol: Protocol, input: &api::Channel) -> Result<&str, Status> {
    let endpoint = input.endpoint.trim();
    if protocol != Protocol::Ipostar {
        return Ok(endpoint);
    }
    if (!endpoint.is_empty() && endpoint != IPOSTAR_ENDPOINT)
        || !input.headers.is_empty()
        || (!input.disabled && input.participant_id.trim().is_empty())
    {
        return Err(crate::i18n::status(
            Code::InvalidArgument,
            "server-postman-config",
        ));
    }
    Ok(IPOSTAR_ENDPOINT)
}

pub(super) fn invalid_key() -> Status {
    crate::i18n::status(Code::FailedPrecondition, "server-postman-key")
}

pub(super) fn changed() -> Status {
    crate::modules::stale_change(crate::i18n::status(Code::Aborted, "server-postman-changed"))
}

fn wrong_account() -> Status {
    crate::i18n::status(Code::FailedPrecondition, "server-postman-account")
}

pub(super) fn require_active(channel: &Channel) -> Result<(), Status> {
    if channel.disabled {
        return Err(crate::i18n::status(
            Code::FailedPrecondition,
            "server-postman-disabled",
        ));
    }
    Ok(())
}

pub(super) fn environment(sandbox: Option<bool>) -> api::ProviderEnvironment {
    match sandbox {
        Some(true) => api::ProviderEnvironment::Sandbox,
        Some(false) => api::ProviderEnvironment::Production,
        None => api::ProviderEnvironment::Unspecified,
    }
}

fn connector(channel: &Channel) -> Result<Provider<'_>, Status> {
    service::ready(channel)?;
    match channel.protocol {
        Protocol::SapiSk => Ok(Provider::sapi(
            &channel.endpoint,
            &channel.credentials,
            &channel.headers,
        )),
        Protocol::Ipostar => {
            if channel.endpoint != IPOSTAR_ENDPOINT
                || !channel.headers.is_empty()
                || (!channel.disabled && channel.participant_id.is_empty())
            {
                return Err(wrong_account());
            }
            Provider::ipostar(&channel.credentials["api_key"]).map_err(provider_failed)
        }
    }
}

pub(super) async fn test(
    db: &DatabaseContext,
    schema: i64,
    channel: &Channel,
) -> Result<api::TestChannelResponse, Status> {
    let test = probe(channel).await?;
    if channel.protocol == Protocol::Ipostar {
        let mut tx = db.begin().await.map_err(crate::error::internal)?;
        let environment = if channel.disabled {
            check_environment(&mut tx, schema, channel.id, test.environment()).await
        } else {
            pin_environment(&mut tx, schema, channel.id, test.environment()).await
        };
        if let Err(error) = environment {
            drop(tx);
            note_activation(db, schema, channel.id, &error).await;
            return Err(error);
        }
        storage::lock_receiver(&mut tx, schema, channel).await?;
        tx.commit().await.map_err(crate::error::database)?;
    }
    Ok(test)
}

pub(super) async fn pin_environment(
    connection: &mut sqlx::PgConnection,
    schema: i64,
    id: i64,
    expected: api::ProviderEnvironment,
) -> Result<(), Status> {
    let sandbox = match expected {
        api::ProviderEnvironment::Sandbox => true,
        api::ProviderEnvironment::Production => false,
        _ => return Err(wrong_account()),
    };
    check_environment(connection, schema, id, expected).await?;
    let updated = sqlx::query(
        "UPDATE einvoicing_channels SET sandbox = $3, activated = FALSE
         WHERE schema_id = $1 AND id = $2 AND (sandbox IS NULL OR sandbox = $3)",
    )
    .bind(schema).bind(id).bind(sandbox)
    .execute(connection).await.map_err(crate::error::internal)?;
    if updated.rows_affected() != 1 {
        return Err(wrong_account());
    }
    Ok(())
}

/// An activated sandbox account is still the same account, only not a try any
/// more. Sandbox and real invoices stay on separate connections.
pub(super) fn is_activation(error: &Status) -> bool {
    problem::Problem::in_status(error).is_some_and(|problem| problem.kind == api::PostmanProblemKind::Activated)
}

/// The saved key now sends for real. The mark lets the page offer the step,
/// and nothing can finish the tries that are still open.
pub(super) async fn note_activation(db: &DatabaseContext, schema: i64, id: i64, error: &Status) {
    if is_activation(error) {
        mark_activated(db, id).await;
        storage::let_go(db, schema, id).await;
    }
}

pub(super) async fn mark_activated(db: &DatabaseContext, id: i64) {
    let marked = sqlx::query("UPDATE einvoicing_channels SET activated = TRUE WHERE id = $1 AND sandbox AND NOT activated")
        .bind(id).execute(db.pool()).await;
    if let Err(error) = marked {
        tracing::warn!(id, ?error, "Could not mark an activated sandbox account");
    }
}

pub(super) async fn check_environment(
    connection: &mut sqlx::PgConnection,
    schema: i64,
    id: i64,
    expected: api::ProviderEnvironment,
) -> Result<(), Status> {
    let pinned = sqlx::query_scalar::<_, Option<bool>>(
        "SELECT sandbox FROM einvoicing_channels WHERE schema_id = $1 AND id = $2",
    )
    .bind(schema)
    .bind(id)
    .fetch_optional(&mut *connection)
    .await
    .map_err(crate::error::internal)?
    .ok_or_else(changed)?;
    if pinned == Some(true) && expected == api::ProviderEnvironment::Production {
        return Err(match storage::real_connection(connection, id).await? {
            Some(_) => problem::Problem::finished(),
            None => problem::Problem::activated(),
        }.into());
    }
    if pinned.is_some() && environment(pinned) != expected {
        return Err(wrong_account());
    }
    Ok(())
}

pub(super) async fn probe(channel: &Channel) -> Result<api::TestChannelResponse, Status> {
    let test = connector(channel)?
        .test(&channel.participant_id)
        .await
        .map_err(|failure| {
            if channel.protocol == Protocol::Ipostar && failure.http_status == 401 {
                invalid_key()
            } else if channel.protocol == Protocol::Ipostar
                && failure.kind == digital_postman::FailureKind::AccountMismatch
                && !channel.participant_id.is_empty() {
                crate::i18n::status(Code::FailedPrecondition, "server-postman-id")
            } else if channel.protocol.postman().capabilities().credit {
                provider_failed(failure)
            } else {
                super::provider_status(failure)
            }
        })?;
    Ok(api::TestChannelResponse {
        token_seconds: i64::try_from(test.token_seconds).unwrap_or(i64::MAX),
        inbox_readable: test.inbox_readable,
        environment: environment(test.sandbox).into(),
        company_id: test.company_id,
        company_name: test.company_name,
        participant_id: test.participant_id,
    })
}

/// Authenticate before handing the provider any XML or using a saved cursor.
/// Rotation may change a key, never the participant or its environment.
pub(super) async fn connect<'a>(
    db: &DatabaseContext,
    profile: &str,
    schema: i64,
    channel: &'a Channel,
) -> Result<(Provider<'a>, Option<bool>), Status> {
    require_active(channel)?;
    authenticate(db, profile, schema, channel).await
}

/// Historical evidence still belongs to this provider and pinned account.
pub(super) async fn authenticate<'a>(
    db: &DatabaseContext,
    profile: &str,
    schema: i64,
    channel: &'a Channel,
) -> Result<(Provider<'a>, Option<bool>), Status> {
    let provider = connector(channel)?;
    if provider.kind() != Kind::Ipostar {
        return Ok((provider, None));
    }
    let account = provider
        .account(&channel.participant_id)
        .await
        .map_err(provider_failed)?;
    let sandbox = verify_account(db, profile, schema, channel, account).await?;
    Ok((provider, Some(sandbox)))
}

async fn verify_account(
    db: &DatabaseContext,
    profile: &str,
    schema: i64,
    channel: &Channel,
    account: digital_postman::Test,
) -> Result<bool, Status> {
    let sandbox = account.sandbox.ok_or_else(wrong_account)?;
    if !account
        .participant_id
        .eq_ignore_ascii_case(&channel.participant_id)
    {
        return Err(wrong_account());
    }
    let mut tx = db.begin().await.map_err(crate::error::internal)?;
    if service::require_enabled(&mut tx, profile).await? != schema {
        return Err(changed());
    }
    let pinned = pin_environment(&mut tx, schema, channel.id, environment(Some(sandbox))).await;
    if let Err(error) = pinned {
        drop(tx);
        note_activation(db, schema, channel.id, &error).await;
        return Err(error);
    }
    storage::lock_receiver(&mut tx, schema, channel).await?;
    tx.commit().await.map_err(crate::error::database)?;
    Ok(sandbox)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_setup_pins_destination_and_allows_only_disabled_discovery() {
        let mut channel = api::Channel {
            disabled: true,
            ..Default::default()
        };
        assert_eq!(
            endpoint(Protocol::Ipostar, &channel).unwrap(),
            IPOSTAR_ENDPOINT
        );
        channel.disabled = false;
        assert!(endpoint(Protocol::Ipostar, &channel).is_err());
        channel.participant_id = "0245:1234567890".into();
        assert_eq!(
            endpoint(Protocol::Ipostar, &channel).unwrap(),
            IPOSTAR_ENDPOINT
        );
        channel.endpoint = "https://other.invalid".into();
        assert!(endpoint(Protocol::Ipostar, &channel).is_err());
        channel.endpoint = IPOSTAR_ENDPOINT.into();
        channel
            .headers
            .insert("X-API-Key".into(), "reflected".into());
        assert!(endpoint(Protocol::Ipostar, &channel).is_err());
    }

    #[test]
    fn providers_advertise_only_supported_operations() {
        use api::ProviderCapability::*;
        for protocol in [Protocol::SapiSk, Protocol::Ipostar] {
            let advertised = capabilities(protocol);
            assert!(advertised.contains(&(Receive as i32)));
            for feature in [Send, Validate, ParticipantLookup, SandboxInbox] {
                assert!(!advertised.contains(&(feature as i32)));
            }
        }
        for feature in [InvoiceWarnings, Pdf, DownloadHistory, Credit, ReceivedEnvelope, InvoiceAnswers, Evidence, Receipt] {
            assert!(capabilities(Protocol::Ipostar).contains(&(feature as i32)));
            assert!(!capabilities(Protocol::SapiSk).contains(&(feature as i32)));
        }
        let track = api::ProviderCapability::Track as i32;
        assert!(!capabilities(Protocol::SapiSk).contains(&track));
        assert!(capabilities(Protocol::Ipostar).contains(&track));
        assert_eq!(Protocol::Ipostar.credentials(), &["api_key"]);
        assert_eq!(
            Protocol::Ipostar,
            Protocol::parse(Protocol::Ipostar.as_str()).unwrap()
        );
        assert!(Protocol::from_proto(12345).is_err());
    }
}
