CREATE TABLE accounting_transfer_settings (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    unrestricted_transfers BOOLEAN NOT NULL DEFAULT FALSE,
    deleted BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE UNIQUE INDEX accounting_transfer_settings_singleton
    ON accounting_transfer_settings(schema_id) WHERE deleted = FALSE;

CREATE TABLE accounting_closing_accounts (
    id BIGSERIAL PRIMARY KEY,
    schema_id BIGINT NOT NULL REFERENCES schemas(id) ON DELETE CASCADE,
    account BIGINT NOT NULL,
    account_version BIGINT NOT NULL,
    deleted BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE UNIQUE INDEX accounting_closing_accounts_unique
    ON accounting_closing_accounts(schema_id, account) WHERE deleted = FALSE;
