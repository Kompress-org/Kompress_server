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

CREATE TABLE profile_enabled_rate_sources (
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    source_id TEXT NOT NULL CHECK (BTRIM(source_id) <> ''),
    enabled_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (schema_id, source_id)
);

CREATE TABLE profile_foreign_currency_sources (
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    foreign_currency TEXT NOT NULL CHECK (foreign_currency ~ '^[A-Z]{3}$'),
    source_id TEXT NOT NULL,
    enabled_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (schema_id, foreign_currency, source_id),
    FOREIGN KEY (schema_id, source_id)
        REFERENCES profile_enabled_rate_sources(schema_id, source_id) ON DELETE CASCADE
);

CREATE TABLE profile_foreign_currency_source_defaults (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL,
    foreign_currency TEXT NOT NULL,
    source_id TEXT NOT NULL,
    selected_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (schema_id, foreign_currency, source_id)
        REFERENCES profile_foreign_currency_sources(schema_id, foreign_currency, source_id)
        ON DELETE CASCADE
);
CREATE INDEX idx_profile_currency_source_defaults_latest
    ON profile_foreign_currency_source_defaults
       (schema_id, foreign_currency, id DESC);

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

CREATE FUNCTION prevent_profile_rate_configuration_mutation()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    -- A profile deletion is the only supported way to remove these rows.
    -- PostgreSQL executes ON DELETE CASCADE through nested RI triggers, while
    -- a direct configuration delete enters this trigger at depth one.
    IF TG_OP = 'DELETE' AND pg_trigger_depth() > 1 THEN
        RETURN OLD;
    END IF;
    RAISE EXCEPTION 'Profile exchange-rate configuration is append-only'
        USING ERRCODE = '55000';
END;
$$;

CREATE TRIGGER profile_enabled_rate_sources_append_only
BEFORE UPDATE OR DELETE ON profile_enabled_rate_sources FOR EACH ROW
EXECUTE FUNCTION prevent_profile_rate_configuration_mutation();
CREATE TRIGGER profile_foreign_currency_sources_append_only
BEFORE UPDATE OR DELETE ON profile_foreign_currency_sources FOR EACH ROW
EXECUTE FUNCTION prevent_profile_rate_configuration_mutation();
CREATE TRIGGER profile_foreign_currency_source_defaults_append_only
BEFORE UPDATE OR DELETE ON profile_foreign_currency_source_defaults FOR EACH ROW
EXECUTE FUNCTION prevent_profile_rate_configuration_mutation();
