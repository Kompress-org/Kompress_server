-- Add migration script here
CREATE TABLE schemas (
    id BIGSERIAL PRIMARY KEY,
    name TEXT NOT NULL UNIQUE,
    created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
    description TEXT,
    is_active BOOLEAN DEFAULT TRUE,
    accounting_currency TEXT CHECK (accounting_currency ~ '^[A-Z]{3}$'),
    rate_source_id TEXT,
    CONSTRAINT schemas_exchange_rate_fundamentals_complete CHECK (
        (accounting_currency IS NULL AND rate_source_id IS NULL)
        OR (accounting_currency IS NOT NULL AND rate_source_id IS NOT NULL)
    ),
    CONSTRAINT schemas_ecb_requires_eur CHECK (
        rate_source_id IS DISTINCT FROM 'ecb' OR accounting_currency = 'EUR'
    ),
    CONSTRAINT schemas_known_rate_source CHECK (
        rate_source_id IS NULL OR rate_source_id IN ('ecb')
    )
);

CREATE TABLE profile_enabled_foreign_currencies (
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    currency TEXT NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    enabled_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (schema_id, currency)
);

CREATE FUNCTION prevent_profile_exchange_rate_fundamental_mutation()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.accounting_currency IS NOT NULL AND ROW(
        NEW.accounting_currency, NEW.rate_source_id
    ) IS DISTINCT FROM ROW(
        OLD.accounting_currency, OLD.rate_source_id
    ) THEN
        RAISE EXCEPTION 'Profile accounting currency and rate source are immutable'
            USING ERRCODE = '55000';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER schemas_exchange_rate_fundamentals_immutable
BEFORE UPDATE ON schemas FOR EACH ROW
EXECUTE FUNCTION prevent_profile_exchange_rate_fundamental_mutation();

CREATE FUNCTION prevent_profile_currency_removal()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'Enabled profile currencies are append-only'
        USING ERRCODE = '55000';
END;
$$;

CREATE TRIGGER profile_enabled_foreign_currencies_append_only
BEFORE UPDATE OR DELETE ON profile_enabled_foreign_currencies FOR EACH ROW
EXECUTE FUNCTION prevent_profile_currency_removal();
