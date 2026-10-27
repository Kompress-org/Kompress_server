use common::field_type::InventoryField;
use crate::catalog::module_tables::exposure::ExposedTable;

pub(super) const SETTINGS: &str = "stock_settings";
pub(super) const BINDINGS: &str = "stock_inputs";
pub(super) const POLICIES: &str = "stock_policy_versions";
pub(super) const BINDING_REVISIONS: &str = "stock_input_versions";
pub(super) const POOLS: &str = "stock_pools";
pub(super) const OPERATIONS: &str = "stock_jobs";
pub(super) const EVENTS: &str = "stock_moves";
pub(super) const MOVEMENT_REVISIONS: &str = "stock_move_versions";
pub(super) const COST_ACCEPTANCES: &str = "cost_acceptances";
pub(super) const CALCULATIONS: &str = "stock_calcs";
pub(super) const QUANTITY_TARGETS: &str = "stock_targets";
pub(super) const QUANTITY_CONTRIBUTIONS: &str = "stock_contributions";
pub(super) const DOCUMENT_ALLOCATIONS: &str = "doc_allocations";
pub(super) const RESULTS: &str = "stock_results";
pub(super) const RESULT_BINDINGS: &str = "result_outputs";
pub(super) const RESULT_USES: &str = "result_uses";
pub(super) const EDITABLE: &[&str] = &[SETTINGS, BINDINGS, RESULT_BINDINGS];
pub(super) const ALL: &[&str] = &[
    SETTINGS,
    BINDINGS,
    POLICIES,
    BINDING_REVISIONS,
    POOLS,
    OPERATIONS,
    EVENTS,
    MOVEMENT_REVISIONS,
    COST_ACCEPTANCES,
    CALCULATIONS,
    QUANTITY_TARGETS,
    QUANTITY_CONTRIBUTIONS,
    DOCUMENT_ALLOCATIONS,
    RESULTS,
    RESULT_BINDINGS,
    RESULT_USES,
];

pub(super) const BINDING_COLUMNS: &[&str] = &[
    "header_link_column_id",
    "item_column_id",
    "quantity_column_id",
    "date_column_id",
    "location_column_id",
    "destination_column_id",
    "amount_column_id",
    "original_column_id",
    "posting_column_id",
    "ownership_column_id",
    "provisional_column_id",
    "estimate_reason_column_id",
    "estimate_date_column_id",
    "accounting_date_column_id",
];

pub(super) fn declarations() -> Vec<ExposedTable> {
    let settings = ExposedTable::shared(SETTINGS)
        .columns([
            "name",
            "currency",
            "costing_policy",
            "temporal_precision",
            "cutover_date",
            "cutover_instant",
            "provisional_closure",
            "closed_period_treatment",
            "sales_enabled",
            "accounting_enabled",
        ])
        .catalog_managed()
        .display_by("name")
        .logical_type("costing_policy", InventoryField::CostingPolicy)
        .logical_type("temporal_precision", InventoryField::TemporalPrecision)
        .logical_type("provisional_closure", InventoryField::ProvisionalClosure)
        .logical_type(
            "closed_period_treatment",
            InventoryField::ClosedPeriodTreatment,
        );
    let mut binding_columns = vec![
        "name",
        "source_table_id",
        "header_table_id",
        "effect",
        "posting_trigger",
        "amount_semantics",
        "ownership",
        "base_unit",
        "input_unit",
        "unit_numerator",
        "unit_denominator",
        "enabled",
    ];
    binding_columns.extend_from_slice(BINDING_COLUMNS);
    let mut bindings = ExposedTable::shared(BINDINGS)
        .columns(binding_columns)
        .catalog_managed()
        .display_by("name")
        .logical_type("source_table_id", InventoryField::TableRef)
        .logical_type("header_table_id", InventoryField::TableRef)
        .logical_type("effect", InventoryField::BindingEffect)
        .logical_type("posting_trigger", InventoryField::PostingTrigger)
        .logical_type("amount_semantics", InventoryField::AmountSemantics)
        .logical_type("ownership", InventoryField::Ownership);
    for column in BINDING_COLUMNS {
        bindings = bindings.logical_type(*column, InventoryField::ColumnRef);
    }
    vec![
        settings,
        bindings,
        ExposedTable::shared(RESULT_BINDINGS)
            .columns([
                "name",
                "source_table_id",
                "result_column_id",
                "posting_column_id",
            ])
            .catalog_managed()
            .display_by("name")
            .logical_type("source_table_id", InventoryField::TableRef)
            .logical_type("result_column_id", InventoryField::ColumnRef)
            .logical_type("posting_column_id", InventoryField::ColumnRef),
        ExposedTable::shared(RESULT_USES).columns([
            "binding_id",
            "result_id",
            "table_id",
            "record_id",
            "source_revision",
            "actor_id",
        ]),
        ExposedTable::shared(RESULTS)
            .columns([
                "operation_id",
                "calculation_id",
                "pool_id",
                "event_id",
                "previous_result_id",
                "kind",
                "effective_date",
                "effective_instant",
                "quantity_change",
                "acquisition_change",
                "carrying_change",
                "currency",
                "unit",
                "provisional",
                "source_table_id",
                "source_row_id",
                "source_revision",
                "document_number",
                "reason",
                "actor_id",
            ])
            .display_by("document_number"),
        ExposedTable::shared(POLICIES).columns([
            "settings_id",
            "source_revision",
            "policy_version",
            "fingerprint",
            "accepted_by",
        ]),
        ExposedTable::shared(BINDING_REVISIONS).columns([
            "binding_id",
            "source_revision",
            "fingerprint",
            "accepted_by",
        ]),
        ExposedTable::shared(POOLS).columns([
            "item_table_id",
            "item_row_id",
            "base_unit",
            "currency",
            "generation",
            "active_calculation_id",
        ]),
        ExposedTable::shared(OPERATIONS).columns([
            "actor_id",
            "operation_kind",
            "state",
            "applied_at",
        ]),
        ExposedTable::shared(MOVEMENT_REVISIONS).columns([
            "pool_id",
            "event_id",
            "operation_id",
            "calculation_id",
            "actor_id",
        ]),
        ExposedTable::shared(EVENTS).columns([
            "pool_id",
            "operation_id",
            "binding_id",
            "effective_date",
            "effective_instant",
            "effective_sequence",
            "kind",
            "quantity",
            "original_event_id",
            "actor_id",
        ]),
        ExposedTable::shared(COST_ACCEPTANCES).columns([
            "pool_id",
            "operation_id",
            "receipt_event_id",
            "previous_acceptance_id",
            "actor_id",
        ]),
        ExposedTable::shared(CALCULATIONS).columns([
            "pool_id",
            "operation_id",
            "previous_calculation_id",
            "expected_generation",
            "policy_revision_id",
            "calculation_policy_version",
            "state",
            "activated_at",
        ]),
        ExposedTable::shared(QUANTITY_TARGETS).columns([
            "pool_id",
            "quantity_type",
            "unit",
            "adopted_quantity",
            "opening_mode",
            "adoption_calculation_id",
            "adoption_operation_id",
        ]),
        ExposedTable::shared(QUANTITY_CONTRIBUTIONS).columns([
            "operation_id",
            "target_id",
            "calculation_id",
            "event_id",
            "ledger_entry_id",
            "signed_quantity",
        ]),
        ExposedTable::shared(DOCUMENT_ALLOCATIONS).columns([
            "operation_id",
            "event_id",
            "allocation_kind",
            "quantity",
            "amount",
            "currency",
            "reverses_id",
        ]),
    ]
}
