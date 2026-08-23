use jiff::{Timestamp, civil::Date};
use rust_decimal::Decimal;
use thiserror::Error;

use super::{CustomRateObservation, EcbCurrency};
use crate::column_types::money::IsoMoney;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParsedEcbObservation {
    pub rate_date: Date,
    pub currency: EcbCurrency,
    pub units_per_eur: Decimal,
    pub observation_hash: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParsedEcbPayload {
    pub source_payload_hash: String,
    pub observations: Vec<ParsedEcbObservation>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EcbRateObservation {
    pub id: i64,
    pub rate_date: Date,
    pub currency: EcbCurrency,
    pub units_per_eur: Decimal,
    pub fetched_at: Timestamp,
    pub source_payload_hash: String,
    pub observation_hash: String,
    pub import_batch_id: i64,
    pub source_endpoint: String,
}

/// One normalized quote published by a single-pivot source. Every provider
/// adapter must normalize its raw convention (including lot sizes such as
/// "100 JPY") to `foreign units per one pivot unit` before the quote reaches
/// the conversion engine.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PivotQuote {
    pub pivot_currency: EcbCurrency,
    pub foreign_currency: EcbCurrency,
    pub units_per_pivot: Decimal,
}

impl PivotQuote {
    pub fn new(
        pivot_currency: EcbCurrency,
        foreign_currency: EcbCurrency,
        units_per_pivot: Decimal,
    ) -> Result<Self, EcbError> {
        if pivot_currency == foreign_currency || units_per_pivot <= Decimal::ZERO {
            return Err(EcbError::InvalidRateSelection(
                "a pivot quote requires two different currencies and a positive rate".to_string(),
            ));
        }
        Ok(Self {
            pivot_currency,
            foreign_currency,
            units_per_pivot,
        })
    }
}

/// Provider-neutral official observation used by conversion and evidence. Raw
/// provider records remain provider-specific; an adapter snapshots their common
/// immutable provenance into this shape before entering the generic core.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OfficialRateObservation {
    pub source_id: &'static str,
    pub observation_id: i64,
    pub quote: PivotQuote,
    pub rate_date: Date,
    pub fetched_at: Timestamp,
    pub source_payload_hash: String,
    pub observation_hash: String,
    pub import_batch_id: Option<i64>,
    pub source_endpoint: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EcbImportOutcome {
    Imported {
        batch_id: i64,
        requested_from: Date,
        requested_through: Date,
        observation_count: usize,
        inserted_observation_count: u64,
        correction_count: usize,
    },
    UpToDate {
        verified_through: Date,
    },
    SkippedBecauseAnotherImporterIsRunning,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EcbConversionContext {
    OrdinaryTransaction { transaction_date: Date },
    FinancialStatement { statement_date: Date },
    SpecificPublicationDate {
        basis_date: Date,
        publication_date: Date,
    },
    ManualRate {
        basis_date: Date,
        rate_date: Date,
    },
}

impl EcbConversionContext {
    pub fn conversion_basis_date(self) -> Date {
        match self {
            Self::OrdinaryTransaction { transaction_date } => transaction_date,
            Self::FinancialStatement { statement_date } => statement_date,
            Self::SpecificPublicationDate { basis_date, .. } => basis_date,
            Self::ManualRate { basis_date, .. } => basis_date,
        }
    }

    pub fn database_name(self) -> &'static str {
        match self {
            Self::OrdinaryTransaction { .. } => "ordinary_transaction",
            Self::FinancialStatement { .. } => "financial_statement",
            Self::SpecificPublicationDate { .. } => "specific_publication_date",
            Self::ManualRate { .. } => "manual_rate",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ManualRateObservation {
    pub rate_date: Date,
    pub units_per_pivot: Decimal,
}

/// Where the rate that produced a euro figure came from. Euro input needs no rate; a
/// foreign amount records whichever conversion path the caller explicitly selected.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConversionRate {
    AlreadySameCurrency,
    Official(OfficialRateObservation),
    Custom(CustomRateObservation),
    Manual(ManualRateObservation),
}

/// One hop of a pivot-based conversion: `original_money`, in some currency other
/// than the pivot, converted into `pivot_money`, in the pivot currency. Reusable
/// by any single-pivot rate source (see `PivotRateSource` in `pivot_engine.rs`);
/// ECB is the only one that constructs it today, and its pivot is always EUR, but
/// nothing here assumes that -- `pivot_money.currency()` is the pivot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IntoPivotConversion {
    pub(super) original_money: IsoMoney,
    pub(super) pivot_money: IsoMoney,
    pub(super) context: EcbConversionContext,
    pub(super) rate: ConversionRate,
    pub(super) selection_reason: String,
    /// Which rate source's policy governs this hop's profile ("ecb" for every
    /// hop today), or `None` for an `already_same_currency` hop, where no
    /// source was consulted at all. This is about which policy applies, not
    /// about whether *this particular* rate was actually supplied by that
    /// source -- a custom or manual override still happens under the
    /// profile's pinned policy, but the policy's source did not itself
    /// produce the override. See [`Self::observation_source_id`] for that
    /// narrower question.
    pub(super) source_id: Option<&'static str>,
}

impl IntoPivotConversion {
    pub fn original_money(&self) -> IsoMoney {
        self.original_money
    }

    pub fn original_currency(&self) -> EcbCurrency {
        EcbCurrency::from_iso(self.original_money.currency())
    }

    pub fn pivot_money(&self) -> IsoMoney {
        self.pivot_money
    }

    pub fn pivot_currency(&self) -> EcbCurrency {
        EcbCurrency::from_iso(self.pivot_money.currency())
    }

    pub fn context(&self) -> EcbConversionContext {
        self.context
    }

    pub fn rate(&self) -> &ConversionRate {
        &self.rate
    }

    /// The rate source whose policy governs this hop's profile, or `None` for
    /// an `already_same_currency` hop. See [`Self::observation_source_id`]
    /// for whether that source actually supplied this specific rate.
    pub fn policy_source_id(&self) -> Option<&'static str> {
        self.source_id
    }

    /// The rate source that actually supplied this hop's rate as its own
    /// official observation -- `None` for a custom or manual override (a
    /// human entered those, not the policy's source) and for
    /// `already_same_currency` (nothing was consulted). Recording this
    /// separately from [`Self::policy_source_id`] is what keeps a manual
    /// override from being misattributed to the source that merely governs
    /// the profile it was entered under.
    pub fn observation_source_id(&self) -> Option<&'static str> {
        match &self.rate {
            ConversionRate::Official(observation) => Some(observation.source_id),
            _ => None,
        }
    }

    pub fn rate_observation(&self) -> Option<&OfficialRateObservation> {
        match &self.rate {
            ConversionRate::Official(observation) => Some(observation),
            _ => None,
        }
    }

    pub fn custom_rate(&self) -> Option<&CustomRateObservation> {
        match &self.rate {
            ConversionRate::Custom(custom) => Some(custom),
            _ => None,
        }
    }

    pub fn manual_rate(&self) -> Option<&ManualRateObservation> {
        match &self.rate {
            ConversionRate::Manual(manual) => Some(manual),
            _ => None,
        }
    }

    pub fn selection_reason(&self) -> &str {
        &self.selection_reason
    }

    /// Publication date of the rate that was applied, whoever supplied it.
    pub fn rate_date(&self) -> Option<Date> {
        match &self.rate {
            ConversionRate::AlreadySameCurrency => None,
            ConversionRate::Official(observation) => Some(observation.rate_date),
            ConversionRate::Custom(custom) => Some(custom.rate_date),
            ConversionRate::Manual(manual) => Some(manual.rate_date),
        }
    }

    /// The rate that was applied, quoted as foreign units per one pivot unit.
    pub fn units_per_pivot(&self) -> Option<Decimal> {
        match &self.rate {
            ConversionRate::AlreadySameCurrency => None,
            ConversionRate::Official(observation) => Some(observation.quote.units_per_pivot),
            ConversionRate::Custom(custom) => Some(custom.units_per_pivot),
            ConversionRate::Manual(manual) => Some(manual.units_per_pivot),
        }
    }

    pub fn determination_method(&self) -> &'static str {
        determination_method_of(&self.rate)
    }

    pub fn rounding_method(&self) -> &'static str {
        super::NO_ROUNDING_METHOD
    }
}

fn determination_method_of(rate: &ConversionRate) -> &'static str {
    match rate {
        ConversionRate::AlreadySameCurrency => super::SAME_CURRENCY_DETERMINATION_METHOD,
        ConversionRate::Official(_) => super::OFFICIAL_DETERMINATION_METHOD,
        ConversionRate::Custom(_) => super::CUSTOM_DETERMINATION_METHOD,
        ConversionRate::Manual(_) => super::MANUAL_DETERMINATION_METHOD,
    }
}

fn rate_date_of(rate: &ConversionRate) -> Option<Date> {
    match rate {
        ConversionRate::AlreadySameCurrency => None,
        ConversionRate::Official(observation) => Some(observation.rate_date),
        ConversionRate::Custom(custom) => Some(custom.rate_date),
        ConversionRate::Manual(manual) => Some(manual.rate_date),
    }
}

fn units_per_pivot_of(rate: &ConversionRate) -> Option<Decimal> {
    match rate {
        ConversionRate::AlreadySameCurrency => None,
        ConversionRate::Official(observation) => Some(observation.quote.units_per_pivot),
        ConversionRate::Custom(custom) => Some(custom.units_per_pivot),
        ConversionRate::Manual(manual) => Some(manual.units_per_pivot),
    }
}

/// The mirror of `IntoPivotConversion`: `pivot_money`, in the pivot currency,
/// converted into `native_money`, in a profile's native currency. Reusable by any
/// single-pivot rate source; it never appears when the native currency already
/// is the pivot, and never as an `already_same_currency`-style passthrough,
/// because that case needs no rate at all.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FromPivotConversion {
    pub(super) pivot_money: IsoMoney,
    pub(super) native_money: IsoMoney,
    pub(super) context: EcbConversionContext,
    pub(super) rate: ConversionRate,
    pub(super) selection_reason: String,
    pub(super) source_id: Option<&'static str>,
}

impl FromPivotConversion {
    pub fn pivot_money(&self) -> IsoMoney {
        self.pivot_money
    }

    pub fn pivot_currency(&self) -> EcbCurrency {
        EcbCurrency::from_iso(self.pivot_money.currency())
    }

    pub fn native_money(&self) -> IsoMoney {
        self.native_money
    }

    pub fn native_currency(&self) -> EcbCurrency {
        EcbCurrency::from_iso(self.native_money.currency())
    }

    pub fn context(&self) -> EcbConversionContext {
        self.context
    }

    pub fn rate(&self) -> &ConversionRate {
        &self.rate
    }

    /// See [`IntoPivotConversion::policy_source_id`].
    pub fn policy_source_id(&self) -> Option<&'static str> {
        self.source_id
    }

    /// See [`IntoPivotConversion::observation_source_id`].
    pub fn observation_source_id(&self) -> Option<&'static str> {
        match &self.rate {
            ConversionRate::Official(observation) => Some(observation.source_id),
            _ => None,
        }
    }

    pub fn rate_observation(&self) -> Option<&OfficialRateObservation> {
        match &self.rate {
            ConversionRate::Official(observation) => Some(observation),
            _ => None,
        }
    }

    pub fn custom_rate(&self) -> Option<&CustomRateObservation> {
        match &self.rate {
            ConversionRate::Custom(custom) => Some(custom),
            _ => None,
        }
    }

    pub fn manual_rate(&self) -> Option<&ManualRateObservation> {
        match &self.rate {
            ConversionRate::Manual(manual) => Some(manual),
            _ => None,
        }
    }

    pub fn selection_reason(&self) -> &str {
        &self.selection_reason
    }

    pub fn rate_date(&self) -> Option<Date> {
        rate_date_of(&self.rate)
    }

    pub fn units_per_pivot(&self) -> Option<Decimal> {
        units_per_pivot_of(&self.rate)
    }

    pub fn determination_method(&self) -> &'static str {
        determination_method_of(&self.rate)
    }

    pub fn rounding_method(&self) -> &'static str {
        super::NO_ROUNDING_METHOD
    }
}

/// The full conversion of a posting line into whatever currency a profile keeps its
/// books in, entirely in terms of a pivot currency rather than any specific one.
/// Most profiles keep pivot-currency books, so `into_pivot` alone carries the
/// entire conversion. A profile whose native currency is not the pivot needs
/// `from_pivot` too: a single-pivot source has no direct rate between two
/// non-pivot currencies, so that case is always reached by two hops, original
/// currency into the pivot and then the pivot into the native currency, chained
/// through the same pivot-currency amount.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PostingConversion {
    pub(super) original_money: IsoMoney,
    pub(super) native_money: IsoMoney,
    pub(super) into_pivot: Option<IntoPivotConversion>,
    pub(super) from_pivot: Option<FromPivotConversion>,
    pub(super) policy_id: Option<i64>,
}

impl PostingConversion {
    pub(super) fn unchanged(money: IsoMoney) -> Self {
        Self {
            original_money: money,
            native_money: money,
            into_pivot: None,
            from_pivot: None,
            policy_id: None,
        }
    }

    pub(super) fn single_hop_into_pivot(hop: IntoPivotConversion) -> Self {
        Self {
            original_money: hop.original_money(),
            native_money: hop.pivot_money(),
            into_pivot: Some(hop),
            from_pivot: None,
            policy_id: None,
        }
    }

    pub(super) fn single_hop_from_pivot(hop: FromPivotConversion) -> Self {
        Self {
            original_money: hop.pivot_money(),
            native_money: hop.native_money(),
            into_pivot: None,
            from_pivot: Some(hop),
            policy_id: None,
        }
    }

    pub(super) fn chained(into_pivot: IntoPivotConversion, from_pivot: FromPivotConversion) -> Self {
        debug_assert_eq!(into_pivot.pivot_money(), from_pivot.pivot_money());
        Self {
            original_money: into_pivot.original_money(),
            native_money: from_pivot.native_money(),
            into_pivot: Some(into_pivot),
            from_pivot: Some(from_pivot),
            policy_id: None,
        }
    }

    pub fn original_money(&self) -> IsoMoney {
        self.original_money
    }

    pub fn original_currency(&self) -> EcbCurrency {
        EcbCurrency::from_iso(self.original_money.currency())
    }

    pub fn native_money(&self) -> IsoMoney {
        self.native_money
    }

    pub fn into_pivot(&self) -> Option<&IntoPivotConversion> {
        self.into_pivot.as_ref()
    }

    pub fn from_pivot(&self) -> Option<&FromPivotConversion> {
        self.from_pivot.as_ref()
    }

    pub fn policy_id(&self) -> Option<i64> {
        self.policy_id
    }

    pub(super) fn attach_policy(mut self, policy_id: i64) -> Self {
        self.policy_id = Some(policy_id);
        self
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PostedValueReference {
    pub table_definition_id: i64,
    pub record_id: i64,
    pub row_revision: i64,
    pub column_physical_name: String,
}

#[derive(Debug, Error)]
pub enum EcbError {
    #[error("Invalid ECB date range: {from} through {through}")]
    InvalidDateRange { from: Date, through: Date },
    #[error("ECB payload is not valid UTF-8 CSV: {0}")]
    InvalidCsv(String),
    #[error("ECB payload row {row} is invalid: {reason}")]
    InvalidPayloadRow { row: usize, reason: String },
    #[error("ECB payload contains duplicate observation {currency} on {date}")]
    DuplicateObservation { date: Date, currency: String },
    #[error("ECB payload contains a fixture for TARGET closing day {0}")]
    UnexpectedFixtureDate(Date),
    #[error("ECB payload is missing the expected fixture for TARGET business day {0}")]
    MissingFixtureDate(Date),
    #[error(
        "ECB fixture for {date} contains only {actual} currencies; at least {minimum} are required"
    )]
    FixtureTooSmall {
        date: Date,
        actual: usize,
        minimum: usize,
    },
    #[error("ECB response exceeded the maximum accepted payload size")]
    PayloadTooLarge,
    #[error("ECB request failed: {0}")]
    Network(String),
    #[error("ECB database operation failed: {0}")]
    Database(String),
    #[error("ECB scheduling failed: {0}")]
    Scheduling(String),
    #[error(
        "ECB data are verified only through {verified_through:?}, but {required_through} is required"
    )]
    CoverageIncomplete {
        verified_through: Option<Date>,
        required_through: Date,
    },
    #[error("Currency {currency} has no ECB reference rate applicable to {date}")]
    UnsupportedCurrencyForDate { currency: String, date: Date },
    #[error("Custom {currency} rate for {date} is unusable: {reason}")]
    InvalidCustomRate {
        currency: String,
        date: Date,
        reason: String,
    },
    #[error("No custom {currency} rate was entered for {date}, which this posting asked to use")]
    CustomRateNotEntered { currency: String, date: Date },
    #[error("Profile '{profile}' does not exist")]
    UnknownProfile { profile: String },
    #[error(
        "Profile '{profile}' has no custom exchange rate table, so its rates cannot be consulted"
    )]
    CustomRateTableMissing { profile: String },
    #[error("Invalid currency code: {0}")]
    InvalidCurrency(String),
    #[error("Invalid exchange-rate selection: {0}")]
    InvalidRateSelection(String),
    #[error("ECB conversion arithmetic overflowed")]
    ArithmeticOverflow,
    #[error("Observation count does not fit the database representation")]
    ObservationCountOverflow,
    #[error("ECB import is invalid: {0}")]
    InvalidImport(String),
    #[error("ECB conversion evidence is invalid: {0}")]
    InvalidEvidence(String),
    #[error(
        "No rate source is registered for currency {currency}; supported currencies are EUR and \
         whatever ECB publishes a reference rate for"
    )]
    NoRateSourceForCurrency { currency: String },
    #[error(
        "Profile '{profile}' pinned its native currency as {pinned}, which cannot change to \
         {requested} -- a profile's rate-source policy is fixed at provisioning"
    )]
    RateSourcePolicyConflict {
        profile: String,
        pinned: String,
        requested: String,
    },
    #[error(
        "Profile '{profile}' has not pinned a rate-source policy; accounting must be provisioned \
         before conversions can be resolved"
    )]
    RateSourcePolicyMissing { profile: String },
}

impl From<sqlx::Error> for EcbError {
    fn from(error: sqlx::Error) -> Self {
        Self::Database(error.to_string())
    }
}
