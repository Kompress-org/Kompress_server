CREATE TABLE stock_settings (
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
    accounting_enabled BOOLEAN NOT NULL DEFAULT FALSE,
    refresh_snapshot JSONB,
    refresh_reason TEXT,
    refresh_records JSONB NOT NULL DEFAULT '[]',
    refreshed_at TIMESTAMPTZ,
    deleted BOOLEAN NOT NULL DEFAULT FALSE,
    row_revision BIGINT NOT NULL DEFAULT 1,
    version BIGINT NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX inventory_settings_profile ON stock_settings (schema_id);

CREATE TABLE stock_inputs (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    name TEXT NOT NULL,
    source_table_id BIGINT NOT NULL,
    header_table_id BIGINT,
    header_link_column_id BIGINT,
    item_column_id BIGINT NOT NULL,
    quantity_column_id BIGINT NOT NULL,
    date_column_id BIGINT NOT NULL,
    location_column_id BIGINT,
    destination_column_id BIGINT,
    amount_column_id BIGINT,
    original_column_id BIGINT,
    posting_column_id BIGINT,
    ownership_column_id BIGINT,
    provisional_column_id BIGINT,
    estimate_reason_column_id BIGINT,
    estimate_date_column_id BIGINT,
    accounting_date_column_id BIGINT,
    effect TEXT NOT NULL,
    posting_trigger TEXT NOT NULL DEFAULT 'quantity_contribution',
    amount_semantics TEXT NOT NULL DEFAULT 'line_total',
    ownership TEXT NOT NULL DEFAULT 'profile_owned',
    base_unit TEXT NOT NULL,
    input_unit TEXT NOT NULL,
    unit_numerator NUMERIC NOT NULL DEFAULT 1,
    unit_denominator NUMERIC NOT NULL DEFAULT 1,
    enabled BOOLEAN NOT NULL DEFAULT FALSE,
    preflight_fingerprint TEXT,
    deleted BOOLEAN NOT NULL DEFAULT FALSE,
    row_revision BIGINT NOT NULL DEFAULT 1,
    version BIGINT NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX inventory_bindings_source ON stock_inputs (schema_id, source_table_id);
CREATE INDEX inventory_bindings_header ON stock_inputs (schema_id, header_table_id);

CREATE TABLE stock_rules (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    name TEXT NOT NULL,
    effect TEXT NOT NULL,
    binding_id BIGINT REFERENCES stock_inputs(id),
    asset_account_id BIGINT NOT NULL,
    offset_account_id BIGINT NOT NULL,
    recognition_trigger TEXT NOT NULL DEFAULT 'immediate',
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    deleted BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE TABLE stock_rule_versions (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    rule_id BIGINT NOT NULL REFERENCES stock_rules(id),
    source_revision BIGINT NOT NULL,
    fingerprint TEXT NOT NULL,
    snapshot JSONB NOT NULL,
    accepted_by UUID NOT NULL REFERENCES users(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX inventory_accounting_rule_revisions_source ON stock_rule_versions (schema_id, rule_id, id);

CREATE TABLE stock_policy_versions (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    settings_id BIGINT NOT NULL REFERENCES stock_settings(id),
    source_revision BIGINT NOT NULL,
    policy_version BIGINT NOT NULL,
    fingerprint TEXT NOT NULL,
    snapshot JSONB NOT NULL,
    accepted_by UUID NOT NULL REFERENCES users(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX inventory_policy_revisions_profile ON stock_policy_versions (schema_id, settings_id, source_revision);

CREATE TABLE stock_input_versions (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    binding_id BIGINT NOT NULL REFERENCES stock_inputs(id),
    source_revision BIGINT NOT NULL,
    fingerprint TEXT NOT NULL,
    snapshot JSONB NOT NULL,
    accepted_by UUID NOT NULL REFERENCES users(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX inventory_binding_revisions_source ON stock_input_versions (schema_id, binding_id, source_revision);

CREATE TABLE stock_pools (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    item_table_id BIGINT NOT NULL,
    item_row_id BIGINT NOT NULL,
    base_unit TEXT NOT NULL,
    currency TEXT NOT NULL,
    generation BIGINT NOT NULL DEFAULT 0,
    active_calculation_id BIGINT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (schema_id, item_table_id, item_row_id)
);

CREATE TABLE stock_jobs (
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

CREATE TABLE stock_moves (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    pool_id BIGINT NOT NULL REFERENCES stock_pools(id),
    operation_id BIGINT NOT NULL REFERENCES stock_jobs(id),
    binding_id BIGINT REFERENCES stock_inputs(id),
    source_table_id BIGINT,
    source_row_id BIGINT,
    source_revision BIGINT,
    external_identity TEXT,
    effective_date DATE,
    effective_instant TIMESTAMPTZ,
    effective_sequence BIGINT NOT NULL,
    kind TEXT NOT NULL,
    quantity NUMERIC NOT NULL,
    original_event_id BIGINT REFERENCES stock_moves(id),
    payload JSONB NOT NULL,
    source_snapshot JSONB NOT NULL,
    actor_id UUID NOT NULL REFERENCES users(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX inventory_events_history ON stock_moves (schema_id, pool_id, effective_date, effective_instant, effective_sequence, id);
CREATE INDEX inventory_events_source ON stock_moves (schema_id, source_table_id, source_row_id);
CREATE UNIQUE INDEX inventory_events_external ON stock_moves (schema_id, external_identity) WHERE external_identity IS NOT NULL;

-- Movements are corrected through `stock_move_versions`, never in place.
CREATE FUNCTION prevent_stock_history_mutation()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    RAISE EXCEPTION 'Inventory history cannot be changed or deleted'
        USING ERRCODE = '55000';
END;
$$;

CREATE TRIGGER stock_moves_immutable BEFORE UPDATE OR DELETE ON stock_moves
FOR EACH STATEMENT EXECUTE FUNCTION prevent_stock_history_mutation();

CREATE TRIGGER stock_moves_no_truncate BEFORE TRUNCATE ON stock_moves
FOR EACH STATEMENT EXECUTE FUNCTION prevent_stock_history_mutation();

CREATE TABLE cost_acceptances (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    pool_id BIGINT NOT NULL REFERENCES stock_pools(id),
    operation_id BIGINT NOT NULL REFERENCES stock_jobs(id),
    receipt_event_id BIGINT NOT NULL REFERENCES stock_moves(id),
    previous_acceptance_id BIGINT REFERENCES cost_acceptances(id),
    reason TEXT NOT NULL,
    payload JSONB NOT NULL,
    actor_id UUID NOT NULL REFERENCES users(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX inventory_cost_acceptances_receipt ON cost_acceptances (schema_id, receipt_event_id, id);

CREATE TABLE stock_calcs (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    pool_id BIGINT NOT NULL REFERENCES stock_pools(id),
    operation_id BIGINT NOT NULL REFERENCES stock_jobs(id),
    previous_calculation_id BIGINT REFERENCES stock_calcs(id),
    expected_generation BIGINT NOT NULL,
    policy_revision_id BIGINT NOT NULL REFERENCES stock_policy_versions(id),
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

ALTER TABLE stock_pools ADD FOREIGN KEY (active_calculation_id) REFERENCES stock_calcs(id);
CREATE INDEX inventory_calculations_pool ON stock_calcs (schema_id, pool_id, id);

CREATE TABLE stock_targets (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    pool_id BIGINT NOT NULL REFERENCES stock_pools(id),
    location_key TEXT NOT NULL,
    target_table_id BIGINT,
    target_row_id BIGINT,
    target_column_id BIGINT,
    ledger_name TEXT NOT NULL,
    quantity_type SMALLINT NOT NULL,
    unit TEXT NOT NULL,
    adopted_quantity NUMERIC NOT NULL,
    opening_mode TEXT NOT NULL,
    adoption_calculation_id BIGINT REFERENCES stock_calcs(id),
    adoption_operation_id BIGINT NOT NULL REFERENCES stock_jobs(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (schema_id, ledger_name),
    UNIQUE (schema_id, pool_id, location_key)
);

CREATE UNIQUE INDEX inventory_quantity_targets_row ON stock_targets
    (schema_id, target_table_id, target_row_id, target_column_id) WHERE target_table_id IS NOT NULL;

CREATE TABLE stock_contributions (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    operation_id BIGINT NOT NULL REFERENCES stock_jobs(id),
    target_id BIGINT NOT NULL REFERENCES stock_targets(id),
    calculation_id BIGINT NOT NULL REFERENCES stock_calcs(id),
    event_id BIGINT REFERENCES stock_moves(id),
    ledger_entry_id BIGINT,
    signed_quantity NUMERIC NOT NULL,
    evidence JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX inventory_quantity_contributions_operation ON stock_contributions (schema_id, operation_id);

CREATE TABLE doc_allocations (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    operation_id BIGINT NOT NULL REFERENCES stock_jobs(id),
    source_table_id BIGINT NOT NULL,
    source_row_id BIGINT NOT NULL,
    source_revision BIGINT NOT NULL,
    event_id BIGINT NOT NULL REFERENCES stock_moves(id),
    allocation_kind TEXT NOT NULL,
    quantity NUMERIC NOT NULL,
    amount NUMERIC NOT NULL,
    currency TEXT NOT NULL,
    evidence JSONB NOT NULL,
    reverses_id BIGINT REFERENCES doc_allocations(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX inventory_document_allocations_source ON doc_allocations (schema_id, source_table_id, source_row_id);
CREATE INDEX inventory_document_allocations_event ON doc_allocations (schema_id, event_id);

CREATE TABLE stock_obligations (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    calculation_id BIGINT NOT NULL REFERENCES stock_calcs(id),
    event_id BIGINT REFERENCES stock_moves(id),
    effect TEXT NOT NULL,
    rule_id BIGINT NOT NULL REFERENCES stock_rules(id),
    state TEXT NOT NULL,
    recognition_date DATE NOT NULL,
    amount NUMERIC NOT NULL,
    currency TEXT NOT NULL,
    journal_id BIGINT,
    previous_obligation_id BIGINT REFERENCES stock_obligations(id),
    evidence JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX inventory_accounting_obligations_pending ON stock_obligations (schema_id, state, recognition_date);
CREATE INDEX inventory_accounting_obligations_event ON stock_obligations (schema_id, event_id, effect, id);

CREATE TABLE stock_runs (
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

CREATE TABLE stock_run_items (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id),
    run_id BIGINT NOT NULL REFERENCES stock_runs(id),
    obligation_id BIGINT NOT NULL REFERENCES stock_obligations(id),
    journal_id BIGINT NOT NULL,
    evidence JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (schema_id, obligation_id)
);
