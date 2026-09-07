-- Add migration script here
CREATE TABLE schemas (
    id BIGSERIAL PRIMARY KEY,
    name TEXT NOT NULL UNIQUE,
    created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
    description TEXT,
    is_active BOOLEAN DEFAULT TRUE,
    accounting_currency TEXT CHECK (accounting_currency ~ '^[A-Z]{3}$')
);

INSERT INTO schemas (name) VALUES ('global');
CREATE SCHEMA "global";

CREATE FUNCTION prevent_profile_exchange_rate_fundamental_mutation()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.accounting_currency IS NOT NULL
       AND NEW.accounting_currency IS DISTINCT FROM OLD.accounting_currency THEN
        RAISE EXCEPTION 'Profile accounting currency is immutable'
            USING ERRCODE = '55000';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER schemas_exchange_rate_fundamentals_immutable
BEFORE UPDATE ON schemas FOR EACH ROW
EXECUTE FUNCTION prevent_profile_exchange_rate_fundamental_mutation();
