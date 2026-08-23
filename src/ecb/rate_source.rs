//! The rate-source registry: which providers exist, and pinning + recalling
//! which one prices a given profile's native currency.
//!
//! A currency does not belong to a provider globally -- there is no map from
//! currency to "the" source that prices it. Each registered provider simply
//! declares, for itself, which currencies it covers ([`RateSourceDescriptor::covers_currency`]).
//! Provisioning searches the registry once, to choose a provider for a profile's
//! new native currency; from then on the profile's own pinned policy is asked
//! directly whether it covers a given transaction's currency, never the registry.

use jiff::civil::Date;
use jiff_sqlx::ToSqlx;
use sqlx::{PgConnection, PgPool, Postgres, Row, Transaction};

use super::native_conversion::ECB_PIVOT_SOURCE;
use super::pivot_engine::PivotRateSource;
use super::{EcbConversionContext, EcbCurrency, EcbError, OfficialRateObservation};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RateSourceInfo {
    pub policy_id: i64,
    pub id: &'static str,
    pub pivot_currency: EcbCurrency,
}

/// A rate source, described well enough to register it and to ask it directly
/// whether it covers some currency. This is deliberately synchronous and
/// object-safe (unlike [`super::pivot_engine::PivotRateSource`], which needs
/// async methods to actually perform a conversion) so a plain registry of
/// trait objects can hold every implemented source.
#[tonic::async_trait]
pub(crate) trait RateSourceDescriptor: Sync {
    fn id(&self) -> &'static str;
    fn pivot_currency(&self) -> EcbCurrency;
    /// Whether this source publishes a rate for `currency` at all (a static,
    /// published-coverage question -- whether a rate exists for one specific
    /// date is a separate, dynamic question the conversion hop itself answers).
    fn covers_currency(&self, currency: EcbCurrency) -> bool;
    /// Human-readable description of what this source covers, for error
    /// messages naming what actually is supported.
    fn describe_coverage(&self) -> &'static str;

    /// The provider's conversion adapter. Returning it from the registry keeps
    /// conversion orchestration free of a source-ID switch.
    fn converter(&self) -> &dyn PivotRateSource;

    /// Verify that an official observation still matches the provider's own
    /// immutable raw store and publication rules before evidence is appended.
    /// The generic evidence engine dispatches through this hook and therefore
    /// never needs to know a provider's tables or provenance format.
    async fn validate_official_observation(
        &self,
        connection: &mut PgConnection,
        observation: &OfficialRateObservation,
        context: EcbConversionContext,
    ) -> Result<(), EcbError>;
}

/// Every currently-implemented rate source. Adding a second one (for example a
/// national central bank whose own currency is the pivot) means adding it here
/// and to `native_conversion.rs`'s equivalent of `EcbPivotSource` -- nothing
/// that resolves a currency's source needs to change, because that resolution
/// already goes through this list rather than a per-currency map.
static REGISTERED_SOURCES: &[&dyn RateSourceDescriptor] = &[&ECB_PIVOT_SOURCE];

fn known_source(id: &str) -> Option<&'static dyn RateSourceDescriptor> {
    REGISTERED_SOURCES
        .iter()
        .copied()
        .find(|source| source.id() == id)
}

pub(crate) async fn validate_official_rate_observation(
    connection: &mut PgConnection,
    observation: &OfficialRateObservation,
    context: EcbConversionContext,
) -> Result<(), EcbError> {
    let source = known_source(observation.source_id).ok_or_else(|| {
        EcbError::InvalidEvidence(format!(
            "official rate source '{}' is not registered",
            observation.source_id
        ))
    })?;
    source
        .validate_official_observation(connection, observation, context)
        .await
}

pub(crate) fn registered_conversion_source(
    source: RateSourceInfo,
) -> Result<&'static dyn PivotRateSource, EcbError> {
    known_source(source.id)
        .map(RateSourceDescriptor::converter)
        .ok_or_else(|| {
            EcbError::Database(format!(
                "Rate source '{}' has no registered conversion implementation",
                source.id
            ))
        })
}

/// Pin a profile's native-currency rate source at provisioning time.
/// Provisioning creates the initial immutable version. Later policy changes are
/// represented by new effective-dated rows rather than mutating this one.
///
/// This is the one place the registry is searched by currency alone: choosing
/// which source a brand-new native currency should be pinned to. Every later
/// question ("can this profile convert a transaction in currency X") is put to
/// the already-pinned source directly, never back to this search.
///
/// A currency can only be *natively* pinned to a source whose own pivot it is
/// -- `covers_currency` is not enough here. ECB covers CZK (it publishes a
/// euro-referenced CZK rate), but ECB's pivot is EUR, not CZK. Pinning a CZK
/// native currency to ECB would silently choose a derived cross-rate policy.
/// That policy decision belongs in an explicit CZK source implementation, not
/// in generic conversion plumbing. Only a source whose pivot equals the
/// requested native currency may be pinned here.
pub(crate) async fn pin_native_currency_rate_source(
    tx: &mut Transaction<'_, Postgres>,
    schema_id: i64,
    profile_name: &str,
    native_currency: EcbCurrency,
) -> Result<RateSourceInfo, EcbError> {
    let source = REGISTERED_SOURCES
        .iter()
        .find(|source| source.pivot_currency() == native_currency)
        .ok_or_else(|| EcbError::NoRateSourceForCurrency {
            currency: native_currency.code().to_string(),
        })?;
    let existing = sqlx::query_as::<_, (i64, String, String, String)>(
        r#"SELECT id, native_currency, source_id, pivot_currency
           FROM profile_rate_source_policy
           WHERE schema_id = $1
           ORDER BY effective_from DESC
           LIMIT 1"#,
    )
    .bind(schema_id)
    .fetch_optional(&mut **tx)
    .await?;
    if let Some((policy_id, pinned_currency, source_id, pivot_currency)) = existing {
        if pinned_currency != native_currency.code() {
            return Err(EcbError::RateSourcePolicyConflict {
                profile: profile_name.to_string(),
                pinned: pinned_currency,
                requested: native_currency.code().to_string(),
            });
        }
        if source_id != source.id() || pivot_currency != source.pivot_currency().code() {
            return Err(EcbError::RateSourcePolicyConflict {
                profile: profile_name.to_string(),
                pinned: format!("{pinned_currency} via {source_id}/{pivot_currency}"),
                requested: format!(
                    "{} via {}/{}",
                    native_currency.code(),
                    source.id(),
                    source.pivot_currency().code()
                ),
            });
        }
        return Ok(RateSourceInfo {
            policy_id,
            id: source.id(),
            pivot_currency: source.pivot_currency(),
        });
    }
    let inserted = sqlx::query(
        r#"INSERT INTO profile_rate_source_policy (
               schema_id, native_currency, source_id, pivot_currency,
               effective_from, reason
           )
           VALUES ($1, $2, $3, $4, '-infinity'::DATE, $5)
           RETURNING id"#,
    )
    .bind(schema_id)
    .bind(native_currency.code())
    .bind(source.id())
    .bind(source.pivot_currency().code())
    .bind("Initial accounting provisioning")
    .fetch_one(&mut **tx)
    .await?;
    Ok(RateSourceInfo {
        policy_id: inserted.try_get("id")?,
        id: source.id(),
        pivot_currency: source.pivot_currency(),
    })
}

/// The native currency and pinned rate source a profile's accounting was
/// provisioned with. This is the one place posting and preview should learn a
/// profile's native currency from -- never from re-deriving or defaulting it,
/// since which source prices it is a fact fixed at provisioning, not something
/// to guess at conversion time.
pub(crate) async fn native_currency_rate_source_on_connection(
    connection: &mut PgConnection,
    profile_name: &str,
    effective_on: Date,
) -> Result<(EcbCurrency, RateSourceInfo), EcbError> {
    let row = sqlx::query_as::<_, (i64, String, String, String)>(
        r#"SELECT policy.id, policy.native_currency, policy.source_id, policy.pivot_currency
           FROM profile_rate_source_policy policy
           JOIN schemas profile ON profile.id = policy.schema_id
           WHERE profile.name = $1
             AND policy.effective_from <= $2
           ORDER BY policy.effective_from DESC
           LIMIT 1"#,
    )
    .bind(profile_name)
    .bind(effective_on.to_sqlx())
    .fetch_optional(&mut *connection)
    .await?
    .ok_or_else(|| EcbError::RateSourcePolicyMissing {
        profile: profile_name.to_string(),
    })?;
    let native_currency = EcbCurrency::from_stored_code(&row.1)?;
    let pivot_currency = EcbCurrency::from_stored_code(&row.3)?;
    let id = known_source(&row.2)
        .ok_or_else(|| {
            EcbError::Database(format!(
                "Unknown rate source '{}' pinned for a profile",
                row.2
            ))
        })?
        .id();
    Ok((
        native_currency,
        RateSourceInfo {
            policy_id: row.0,
            id,
            pivot_currency,
        },
    ))
}

pub(crate) async fn native_currency_rate_source(
    pool: &PgPool,
    profile_name: &str,
    effective_on: Date,
) -> Result<(EcbCurrency, RateSourceInfo), EcbError> {
    let mut connection = pool.acquire().await?;
    native_currency_rate_source_on_connection(&mut connection, profile_name, effective_on).await
}

/// Ask the specific source named by `source.id` (the one already pinned for a
/// profile) whether it covers `currency` -- never a fresh search across every
/// registered source. Used when a posting's transaction currency is not the
/// profile's native currency: the pinned source, not the registry, decides
/// whether it can be converted at all.
pub(crate) fn pinned_source_covers_currency(source: RateSourceInfo, currency: EcbCurrency) -> bool {
    known_source(source.id).is_some_and(|descriptor| descriptor.covers_currency(currency))
}

/// What the profile's pinned source actually covers, for an error message that
/// names it rather than leaving a rejection unexplained.
pub(crate) fn describe_pinned_source_coverage(source: RateSourceInfo) -> &'static str {
    known_source(source.id)
        .map(RateSourceDescriptor::describe_coverage)
        .unwrap_or("no currencies (unknown rate source)")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_ecb_source_is_registered_and_covers_eur() {
        assert!(pinned_source_covers_currency(
            RateSourceInfo {
                policy_id: 1,
                id: "ecb",
                pivot_currency: EcbCurrency::eur(),
            },
            EcbCurrency::eur(),
        ));
    }

    #[test]
    fn an_unknown_pinned_source_covers_nothing() {
        assert!(!pinned_source_covers_currency(
            RateSourceInfo {
                policy_id: 1,
                id: "not-a-real-source",
                pivot_currency: EcbCurrency::eur(),
            },
            EcbCurrency::eur(),
        ));
    }
}
