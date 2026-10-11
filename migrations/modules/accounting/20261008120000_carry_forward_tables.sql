-- Carry-forward is edited as three linked tables in the ordinary records UI:
-- a transfer reads one predecessor year, its values say what is taken, and
-- each value's destinations say where it lands and how much of it.
-- Field shapes per kind are checked in Rust when rows are written.
CREATE TABLE accounting_carry_forward_transfers (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    -- Annual period of the predecessor year; NULL for a first year.
    source_period_id BIGINT REFERENCES accounting_periods(id),
    -- Units of the predecessor's currency per one unit of this profile's.
    conversion_rate NUMERIC,
    conversion_reason TEXT,
    deleted BOOLEAN NOT NULL DEFAULT FALSE,
    row_revision BIGINT NOT NULL DEFAULT 1,
    version BIGINT NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX accounting_carry_forward_transfers_profile
    ON accounting_carry_forward_transfers (schema_id);
CREATE INDEX accounting_carry_forward_transfers_source
    ON accounting_carry_forward_transfers (source_period_id);

CREATE TABLE accounting_carry_forward_values (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    transfer_id BIGINT NOT NULL REFERENCES accounting_carry_forward_transfers(id),
    transfer_version BIGINT NOT NULL DEFAULT 1,
    kind TEXT NOT NULL,
    source_account TEXT,
    include_assets BOOLEAN NOT NULL DEFAULT FALSE,
    include_liabilities BOOLEAN NOT NULL DEFAULT FALSE,
    include_expenses BOOLEAN NOT NULL DEFAULT FALSE,
    include_revenue BOOLEAN NOT NULL DEFAULT FALSE,
    manual_amount NUMERIC,
    manual_quantity NUMERIC,
    deleted BOOLEAN NOT NULL DEFAULT FALSE,
    row_revision BIGINT NOT NULL DEFAULT 1,
    version BIGINT NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX accounting_carry_forward_values_transfer
    ON accounting_carry_forward_values (schema_id, transfer_id);

CREATE TABLE accounting_carry_forward_destinations (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    value_id BIGINT NOT NULL REFERENCES accounting_carry_forward_values(id),
    value_version BIGINT NOT NULL DEFAULT 1,
    target_account BIGINT,
    target_account_version BIGINT,
    share TEXT NOT NULL DEFAULT 'whole',
    share_amount NUMERIC,
    -- Written by the server when the predecessor year closes.
    stored_amount NUMERIC,
    stored_quantity NUMERIC,
    stored_from TEXT,
    stored_at TIMESTAMPTZ,
    deleted BOOLEAN NOT NULL DEFAULT FALSE,
    row_revision BIGINT NOT NULL DEFAULT 1,
    version BIGINT NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX accounting_carry_forward_destinations_value
    ON accounting_carry_forward_destinations (schema_id, value_id);

-- Existing rules become one transfer per opening year, one value per rule
-- and one whole destination per value. A former result rule that summed listed
-- accounts keeps each of them as a balance value on the same target; of nested
-- listed accounts only the outermost stays, since its balance holds the rest.
-- A former rule counted an account matching both its classes and its listed
-- accounts once. Split apart they would count it twice, and which accounts the
-- classes hold is known only from the predecessor's catalogue, so a rule with
-- both stops the migration.
DO $$
DECLARE
    rule RECORD;
    found_transfer BIGINT;
    found_value BIGINT;
    found_target BIGINT;
    extra TEXT;
BEGIN
    FOR rule IN
        SELECT stored.*, period.previous_period_id
        FROM accounting_carry_forward_rules stored
        JOIN accounting_periods period ON period.id = stored.target_period_id
        ORDER BY stored.id
    LOOP
        IF cardinality(COALESCE(rule.result_classes, '{}')) > 0
           AND cardinality(COALESCE(rule.result_accounts, '{}')) > 0 THEN
            RAISE EXCEPTION 'Carry-forward rule % sums statement classes and listed accounts together; split it into separate rules before migrating', rule.id;
        END IF;

        SELECT id INTO found_transfer
        FROM accounting_carry_forward_transfers
        WHERE schema_id = rule.schema_id
          AND source_period_id IS NOT DISTINCT FROM rule.previous_period_id;
        IF found_transfer IS NULL THEN
            INSERT INTO accounting_carry_forward_transfers (schema_id, source_period_id)
            VALUES (rule.schema_id, rule.previous_period_id)
            RETURNING id INTO found_transfer;
        END IF;

        SELECT id INTO found_target
        FROM ledger_accounts
        WHERE schema_id = rule.schema_id
          AND full_path = array_to_string(rule.target_account_segments, '/')
          AND deleted = FALSE;

        IF rule.value_kind <> 'result' OR cardinality(COALESCE(rule.result_classes, '{}')) > 0 THEN
            INSERT INTO accounting_carry_forward_values (
                schema_id, transfer_id, kind, source_account,
                include_assets, include_liabilities, include_expenses, include_revenue,
                manual_amount, manual_quantity
            ) VALUES (
                rule.schema_id, found_transfer, rule.value_kind,
                array_to_string(rule.source_account_segments, '/'),
                'A' = ANY (COALESCE(rule.result_classes, '{}')),
                'P' = ANY (COALESCE(rule.result_classes, '{}')),
                'N' = ANY (COALESCE(rule.result_classes, '{}')),
                'V' = ANY (COALESCE(rule.result_classes, '{}')),
                rule.manual_amount, rule.manual_quantity
            ) RETURNING id INTO found_value;
            INSERT INTO accounting_carry_forward_destinations (
                schema_id, value_id, target_account, target_account_version, share
            ) VALUES (rule.schema_id, found_value, found_target, 1, 'whole');
        END IF;

        FOR extra IN
            SELECT DISTINCT listed FROM unnest(rule.result_accounts) listed
            WHERE NOT EXISTS (SELECT 1 FROM unnest(rule.result_accounts) other WHERE starts_with(listed, other || '/'))
        LOOP
            INSERT INTO accounting_carry_forward_values (schema_id, transfer_id, kind, source_account)
            VALUES (rule.schema_id, found_transfer, 'balance', extra)
            RETURNING id INTO found_value;
            INSERT INTO accounting_carry_forward_destinations (
                schema_id, value_id, target_account, target_account_version, share
            ) VALUES (rule.schema_id, found_value, found_target, 1, 'whole');
        END LOOP;
    END LOOP;
END $$;

DROP TABLE accounting_carry_forward_rules;
