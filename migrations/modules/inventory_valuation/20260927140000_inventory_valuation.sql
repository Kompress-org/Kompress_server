CREATE TABLE inventory_settings (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    name TEXT NOT NULL,
    currency TEXT NOT NULL,
    costing_policy TEXT NOT NULL DEFAULT 'fifo',
    temporal_precision TEXT NOT NULL DEFAULT 'date',
    cutover_date DATE,
    cutover_instant TIMESTAMPTZ,
    provisional_closure TEXT NOT NULL DEFAULT 'block',
    closed_period_treatment TEXT NOT NULL DEFAULT 'require_choice',
    sales_enabled BOOLEAN NOT NULL DEFAULT FALSE,
    accounting_enabled BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE INDEX inventory_settings_profile ON inventory_settings (schema_id);

CREATE TABLE inventory_bindings (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    name TEXT NOT NULL,
    source_table_id BIGINT NOT NULL REFERENCES table_definitions(id),
    header_table_id BIGINT REFERENCES table_definitions(id),
    header_link_column_id BIGINT REFERENCES table_definition_columns(id),
    item_column_id BIGINT NOT NULL REFERENCES table_definition_columns(id),
    quantity_column_id BIGINT NOT NULL REFERENCES table_definition_columns(id),
    date_column_id BIGINT NOT NULL REFERENCES table_definition_columns(id),
    location_column_id BIGINT REFERENCES table_definition_columns(id),
    destination_column_id BIGINT REFERENCES table_definition_columns(id),
    amount_column_id BIGINT REFERENCES table_definition_columns(id),
    original_column_id BIGINT REFERENCES table_definition_columns(id),
    posting_column_id BIGINT REFERENCES table_definition_columns(id),
    ownership_column_id BIGINT REFERENCES table_definition_columns(id),
    provisional_column_id BIGINT REFERENCES table_definition_columns(id),
    estimate_reason_column_id BIGINT REFERENCES table_definition_columns(id),
    estimate_date_column_id BIGINT REFERENCES table_definition_columns(id),
    accounting_date_column_id BIGINT REFERENCES table_definition_columns(id),
    effect TEXT NOT NULL,
    posting_trigger TEXT NOT NULL DEFAULT 'quantity_contribution',
    amount_semantics TEXT NOT NULL DEFAULT 'line_total',
    ownership TEXT NOT NULL DEFAULT 'profile_owned',
    base_unit TEXT NOT NULL,
    input_unit TEXT NOT NULL,
    unit_numerator NUMERIC NOT NULL DEFAULT 1,
    unit_denominator NUMERIC NOT NULL DEFAULT 1,
    enabled BOOLEAN NOT NULL DEFAULT FALSE,
    preflight_fingerprint TEXT
);

CREATE INDEX inventory_bindings_source ON inventory_bindings (schema_id, source_table_id);
CREATE INDEX inventory_bindings_header ON inventory_bindings (schema_id, header_table_id);

CREATE TABLE inventory_accounting_rules (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    name TEXT NOT NULL,
    effect TEXT NOT NULL,
    binding_id BIGINT REFERENCES inventory_bindings(id),
    asset_account_id BIGINT NOT NULL,
    offset_account_id BIGINT NOT NULL,
    recognition_trigger TEXT NOT NULL DEFAULT 'immediate',
    enabled BOOLEAN NOT NULL DEFAULT TRUE
);

CREATE TABLE inventory_accounting_rule_revisions (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    rule_id BIGINT NOT NULL REFERENCES inventory_accounting_rules(id),
    source_revision BIGINT NOT NULL,
    fingerprint TEXT NOT NULL,
    snapshot JSONB NOT NULL,
    accepted_by UUID NOT NULL REFERENCES users(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX inventory_accounting_rule_revisions_source ON inventory_accounting_rule_revisions (schema_id, rule_id, id);

CREATE TABLE inventory_policy_revisions (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    settings_id BIGINT NOT NULL REFERENCES inventory_settings(id),
    source_revision BIGINT NOT NULL,
    policy_version BIGINT NOT NULL,
    fingerprint TEXT NOT NULL,
    snapshot JSONB NOT NULL,
    accepted_by UUID NOT NULL REFERENCES users(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX inventory_policy_revisions_profile ON inventory_policy_revisions (schema_id, settings_id, source_revision);

CREATE TABLE inventory_binding_revisions (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    binding_id BIGINT NOT NULL REFERENCES inventory_bindings(id),
    source_revision BIGINT NOT NULL,
    fingerprint TEXT NOT NULL,
    snapshot JSONB NOT NULL,
    accepted_by UUID NOT NULL REFERENCES users(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX inventory_binding_revisions_source ON inventory_binding_revisions (schema_id, binding_id, source_revision);

CREATE TABLE inventory_pools (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    item_table_id BIGINT NOT NULL REFERENCES table_definitions(id),
    item_row_id BIGINT NOT NULL,
    base_unit TEXT NOT NULL,
    currency TEXT NOT NULL,
    generation BIGINT NOT NULL DEFAULT 0,
    active_calculation_id BIGINT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (schema_id, item_table_id, item_row_id)
);

CREATE TABLE inventory_operations (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    actor_id UUID NOT NULL REFERENCES users(id),
    request_key UUID NOT NULL,
    request_fingerprint TEXT NOT NULL,
    operation_kind TEXT NOT NULL,
    reason TEXT NOT NULL,
    state TEXT NOT NULL DEFAULT 'preparing',
    prepared JSONB,
    result JSONB NOT NULL,
    applied_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (schema_id, actor_id, request_key)
);

CREATE TABLE inventory_events (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    pool_id BIGINT NOT NULL REFERENCES inventory_pools(id),
    operation_id BIGINT NOT NULL REFERENCES inventory_operations(id),
    binding_id BIGINT REFERENCES inventory_bindings(id),
    source_table_id BIGINT REFERENCES table_definitions(id),
    source_row_id BIGINT,
    source_revision BIGINT,
    external_identity TEXT,
    effective_date DATE,
    effective_instant TIMESTAMPTZ,
    effective_sequence BIGINT NOT NULL,
    kind TEXT NOT NULL,
    quantity NUMERIC NOT NULL,
    original_event_id BIGINT REFERENCES inventory_events(id),
    payload JSONB NOT NULL,
    source_snapshot JSONB NOT NULL,
    actor_id UUID NOT NULL REFERENCES users(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX inventory_events_history ON inventory_events (schema_id, pool_id, effective_date, effective_instant, effective_sequence, id);
CREATE INDEX inventory_events_source ON inventory_events (schema_id, source_table_id, source_row_id);
CREATE UNIQUE INDEX inventory_events_external ON inventory_events (schema_id, external_identity) WHERE external_identity IS NOT NULL;

CREATE TABLE inventory_cost_acceptances (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    pool_id BIGINT NOT NULL REFERENCES inventory_pools(id),
    operation_id BIGINT NOT NULL REFERENCES inventory_operations(id),
    receipt_event_id BIGINT NOT NULL REFERENCES inventory_events(id),
    previous_acceptance_id BIGINT REFERENCES inventory_cost_acceptances(id),
    reason TEXT NOT NULL,
    payload JSONB NOT NULL,
    actor_id UUID NOT NULL REFERENCES users(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX inventory_cost_acceptances_receipt ON inventory_cost_acceptances (schema_id, receipt_event_id, id);

CREATE TABLE inventory_calculations (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    pool_id BIGINT NOT NULL REFERENCES inventory_pools(id),
    operation_id BIGINT NOT NULL REFERENCES inventory_operations(id),
    previous_calculation_id BIGINT REFERENCES inventory_calculations(id),
    expected_generation BIGINT NOT NULL,
    policy_revision_id BIGINT NOT NULL REFERENCES inventory_policy_revisions(id),
    calculation_policy_version BIGINT NOT NULL,
    state TEXT NOT NULL,
    dependency_fingerprint TEXT NOT NULL,
    dependencies JSONB NOT NULL,
    inputs JSONB NOT NULL,
    result JSONB,
    impact JSONB,
    failure JSONB,
    activated_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

ALTER TABLE inventory_pools ADD FOREIGN KEY (active_calculation_id) REFERENCES inventory_calculations(id);
CREATE INDEX inventory_calculations_pool ON inventory_calculations (schema_id, pool_id, id);

CREATE TABLE inventory_quantity_targets (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    pool_id BIGINT NOT NULL REFERENCES inventory_pools(id),
    location_key TEXT NOT NULL,
    target_table_id BIGINT REFERENCES table_definitions(id),
    target_row_id BIGINT,
    target_column_id BIGINT REFERENCES table_definition_columns(id),
    ledger_name TEXT NOT NULL,
    quantity_type SMALLINT NOT NULL,
    unit TEXT NOT NULL,
    adopted_quantity NUMERIC NOT NULL,
    opening_mode TEXT NOT NULL,
    adoption_calculation_id BIGINT REFERENCES inventory_calculations(id),
    adoption_operation_id BIGINT NOT NULL REFERENCES inventory_operations(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (schema_id, ledger_name),
    UNIQUE (schema_id, pool_id, location_key)
);

CREATE UNIQUE INDEX inventory_quantity_targets_row ON inventory_quantity_targets
    (schema_id, target_table_id, target_row_id, target_column_id) WHERE target_table_id IS NOT NULL;

CREATE TABLE inventory_quantity_contributions (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    operation_id BIGINT NOT NULL REFERENCES inventory_operations(id),
    target_id BIGINT NOT NULL REFERENCES inventory_quantity_targets(id),
    calculation_id BIGINT NOT NULL REFERENCES inventory_calculations(id),
    event_id BIGINT REFERENCES inventory_events(id),
    ledger_entry_id BIGINT REFERENCES quantity_ledger(id),
    signed_quantity NUMERIC NOT NULL,
    evidence JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX inventory_quantity_contributions_operation ON inventory_quantity_contributions (schema_id, operation_id);

CREATE TABLE inventory_document_allocations (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    operation_id BIGINT NOT NULL REFERENCES inventory_operations(id),
    source_table_id BIGINT NOT NULL REFERENCES table_definitions(id),
    source_row_id BIGINT NOT NULL,
    source_revision BIGINT NOT NULL,
    event_id BIGINT NOT NULL REFERENCES inventory_events(id),
    allocation_kind TEXT NOT NULL,
    quantity NUMERIC NOT NULL,
    amount NUMERIC NOT NULL,
    currency TEXT NOT NULL,
    evidence JSONB NOT NULL,
    reverses_id BIGINT REFERENCES inventory_document_allocations(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX inventory_document_allocations_source ON inventory_document_allocations (schema_id, source_table_id, source_row_id);
CREATE INDEX inventory_document_allocations_event ON inventory_document_allocations (schema_id, event_id);

CREATE TABLE inventory_accounting_obligations (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    calculation_id BIGINT NOT NULL REFERENCES inventory_calculations(id),
    event_id BIGINT REFERENCES inventory_events(id),
    effect TEXT NOT NULL,
    rule_id BIGINT NOT NULL REFERENCES inventory_accounting_rules(id),
    state TEXT NOT NULL,
    recognition_date DATE NOT NULL,
    amount NUMERIC NOT NULL,
    currency TEXT NOT NULL,
    journal_id BIGINT,
    previous_obligation_id BIGINT REFERENCES inventory_accounting_obligations(id),
    evidence JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX inventory_accounting_obligations_pending ON inventory_accounting_obligations (schema_id, state, recognition_date);
CREATE INDEX inventory_accounting_obligations_event ON inventory_accounting_obligations (schema_id, event_id, effect, id);

CREATE TABLE inventory_recognition_runs (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    actor_id UUID NOT NULL REFERENCES users(id),
    request_key UUID NOT NULL,
    request_fingerprint TEXT NOT NULL,
    state TEXT NOT NULL,
    prepared JSONB NOT NULL,
    result JSONB,
    applied_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (schema_id, actor_id, request_key)
);

CREATE TABLE inventory_recognition_items (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    run_id BIGINT NOT NULL REFERENCES inventory_recognition_runs(id),
    obligation_id BIGINT NOT NULL REFERENCES inventory_accounting_obligations(id),
    journal_id BIGINT NOT NULL,
    evidence JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (schema_id, obligation_id)
);
