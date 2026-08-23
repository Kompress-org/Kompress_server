mod calendar;
mod conversion;
mod currency;
mod custom_rate;
mod evidence;
pub mod grpc;
mod importer;
mod models;
mod native_conversion;
mod parser;
mod pivot_engine;
mod preview;
mod rate_source;
mod repo;
mod scheduler;
mod selection;
mod status;

pub use calendar::{
    ecb_history_start, expected_publication_dates, is_target_business_day,
    latest_target_business_day_on_or_before, next_target_business_day_after,
};
pub use conversion::{
    OFFICIAL_DETERMINATION_METHOD, SAME_CURRENCY_DETERMINATION_METHOD, MANUAL_DETERMINATION_METHOD,
    NO_ROUNDING_METHOD, convert_to_eur,
};
pub(crate) use conversion::{convert_foreign_money_to_eur, convert_to_eur_on_connection};
pub use currency::EcbCurrency;
pub use custom_rate::{
    ACTIVE_RATE_INDEX, CUSTOM_DETERMINATION_METHOD, CustomRateObservation, convert_to_eur_with_custom_rate,
    custom_rate_on,
};
pub(crate) use custom_rate::constrain_custom_rate_table;
pub(crate) use custom_rate::{
    convert_to_eur_with_custom_rate_on_connection, custom_rate_on_connection,
    duplicate_custom_rate_status, validate_custom_rate_post_input, validate_custom_rate_put_input,
};
pub use evidence::{save_conversion_evidence, save_conversion_evidence_in_transaction};
pub(crate) use evidence::save_posting_conversion_evidence_in_transaction;
pub use importer::{ECB_DATA_ENDPOINT, EcbImporter};
pub use models::{
    ConversionRate, EcbConversionContext, EcbError, EcbImportOutcome, EcbRateObservation,
    FromPivotConversion, IntoPivotConversion, ManualRateObservation, OfficialRateObservation,
    ParsedEcbObservation, ParsedEcbPayload, PivotQuote, PostedValueReference, PostingConversion,
};
pub(crate) use native_conversion::{
    convert_to_native_currency_with_selection, convert_to_native_currency_with_selection_on_connection,
};
pub use parser::{parse_ecb_csv, sha256_hex};
pub use preview::preview_ecb_conversion;
pub use rate_source::RateSourceInfo;
pub(crate) use rate_source::{
    RateSourceDescriptor, describe_pinned_source_coverage, native_currency_rate_source,
    native_currency_rate_source_on_connection, pin_native_currency_rate_source,
    pinned_source_covers_currency,
};
pub use repo::{ecb_observation_on, latest_verified_coverage, required_publication_date};
pub(crate) use repo::ecb_observation_on_connection;
pub use scheduler::{latest_verifiable_date, next_import_at, spawn_ecb_importer};
pub use selection::{
    ResolvedExchangeRateSelection, convert_to_eur_with_selection,
    resolve_exchange_rate_selection,
};
pub(crate) use selection::convert_to_eur_with_selection_on_connection;
pub use status::{EcbImportBatchRow, EcbPipelineStatus, ecb_pipeline_status};
