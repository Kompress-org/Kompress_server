use crate::catalog::module_tables::exposure::ExposedTable;
use crate::catalog::module_tables::reservation::Reservation;

use super::storage::{CONVERSIONS, METADATA};

pub(super) fn declarations() -> Vec<ExposedTable> {
    vec![
        custom_rates(),
        super::currency_sources::declaration(),
        ExposedTable::shared(METADATA)
            .columns([
                "module_id",
                "basis_date",
                "rate_date",
                "target_units",
                "source_units",
                "context",
                "method",
                "rounding",
                "reason",
                "usage",
                "requested_selection",
                "provider_evidence",
            ])
            .display_columns(["module_id", "method", "reason"]),
        ExposedTable::shared(CONVERSIONS)
            .columns([
                "original_amount",
                "original_currency",
                "converted_amount",
                "converted_currency",
                "selected_by_user_id",
                "rate_source",
                "metadata_id",
            ])
            .link("metadata_id", METADATA, "metadata_id_version")
            .display_columns([
                "original_amount",
                "original_currency",
                "converted_amount",
                "converted_currency",
            ]),
    ]
}

pub(super) fn global_declarations() -> Vec<ExposedTable> {
    vec![
        ExposedTable::global("official_rates")
            .reservation(Reservation::Free)
            .columns([
                "source_id",
                "rate_date",
                "accounting_currency",
                "accounting_units",
                "foreign_currency",
                "foreign_units",
                "fetched_at",
                "source_record_key",
                "source_payload_hash",
                "observation_hash",
                "import_batch_id",
            ])
            .created_at("fetched_at")
            .display_columns(["rate_date", "accounting_currency", "foreign_currency"]),
        ExposedTable::global("rate_imports")
            .reservation(Reservation::Free)
            .columns([
                "source_id",
                "requested_from",
                "requested_through",
                "endpoint",
                "status",
                "started_at",
                "completed_at",
                "verified_through_date",
                "source_payload_hash",
                "observation_count",
                "inserted_observation_count",
                "error_message",
            ])
            .created_at("started_at")
            .display_columns(["source_id", "status", "started_at"]),
    ]
}

pub(super) fn custom_rates() -> ExposedTable {
    ExposedTable::shared(super::CUSTOM_EXCHANGE_RATES_TABLE_NAME)
        .reservation(Reservation::ByModule)
        .columns([
            "rate_date",
            "accounting_currency",
            "accounting_units",
            "foreign_currency",
            "foreign_units",
            "note",
        ])
        .catalog_managed()
        .display_columns(["foreign_currency", "rate_date"])
}
