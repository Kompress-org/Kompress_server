-- Authentication and the role/permission store.
--
-- Roles come in two kinds and the kind decides which plane a role acts on:
--
--   structural  shapes the system (profiles, tables, scripts, validations,
--               roles, users, backups). Fixed in Rust, never created at
--               runtime, and never allowed to write row data.
--   data        works inside the tables the structural roles defined. Every
--               data role beyond the seeded ones is created by an admin, and
--               all of its grants live in `role_permissions`.
--
-- The structural roles' permissions are defined in Rust (auth::logic::rbac) so
-- that the policy protecting the system cannot be rewritten through the API.
-- Only data grants are stored here.

CREATE TABLE roles (
    name TEXT PRIMARY KEY,
    kind TEXT NOT NULL CHECK (kind IN ('structural', 'data')),
    -- Built-in roles cannot be renamed or deleted through the API.
    built_in BOOLEAN NOT NULL,
    -- Role inheritance. A role inherits every grant its parent holds.
    parent TEXT REFERENCES roles(name) ON DELETE RESTRICT
);

INSERT INTO roles (name, kind, built_in, parent) VALUES
    ('superadmin', 'structural', TRUE, NULL),
    ('admin', 'structural', TRUE, NULL),
    -- Every fresh registration lands here: a data role holding nothing at all
    -- until an admin grants it something or moves the user elsewhere.
    ('guest', 'data', TRUE, NULL),
    -- Seeded for convenience, but deliberately not built in: it starts empty
    -- and an admin decides what an accountant may do in this deployment.
    ('accountant', 'data', FALSE, NULL);

-- Data grants. `object` is the canonical object string produced by
-- auth::logic::rbac::object, e.g. `data:acme/invoices`, `data:acme/*`,
-- `data:*` or `journal:acme`. `action` is one of read/insert/update/delete.
CREATE TABLE role_permissions (
    role TEXT NOT NULL REFERENCES roles(name) ON DELETE CASCADE,
    object TEXT NOT NULL,
    action TEXT NOT NULL,
    granted_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (role, object, action)
);

CREATE INDEX idx_role_permissions_role ON role_permissions(role);

-- A single counter bumped on every role or grant change. Tokens carry the
-- version they were minted under, so a permission change invalidates every
-- token issued before it and the next request forces a fresh login.
CREATE TABLE rbac_policy_version (
    singleton BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
    version BIGINT NOT NULL DEFAULT 1
);

INSERT INTO rbac_policy_version (singleton) VALUES (TRUE);

CREATE TABLE IF NOT EXISTS users (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    username VARCHAR(255) NOT NULL UNIQUE,
    email VARCHAR(255) UNIQUE,
    -- NULL means the account has never had a password set. Such an account
    -- cannot authenticate; the only call it accepts is SetInitialPassword.
    password_hash VARCHAR(255),
    role TEXT NOT NULL DEFAULT 'guest' REFERENCES roles(name) ON DELETE RESTRICT,
    timezone TEXT NOT NULL DEFAULT 'UTC',
    phone_country TEXT NOT NULL,
    token_epoch INTEGER NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT users_phone_country_format CHECK (phone_country ~ '^[A-Z]{2}$')
);

-- Bootstrap accounts for a fresh database. Both start without a password, so
-- the first thing anyone must do is claim them through SetInitialPassword.
INSERT INTO users (username, email, password_hash, role, timezone, phone_country) VALUES
    ('superadmin', NULL, NULL, 'superadmin', 'UTC', 'SK'),
    ('admin', NULL, NULL, 'admin', 'UTC', 'SK');

-- Add an index for faster lookups
CREATE INDEX idx_users_email_username ON users(email, username);

-- Create JWT sessions table
CREATE TABLE user_sessions (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    jwt_token TEXT NOT NULL UNIQUE,
    expires_at TIMESTAMPTZ NOT NULL,
    revoked BOOLEAN NOT NULL DEFAULT false,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- Add indexes
CREATE INDEX idx_sessions_user ON user_sessions(user_id);
CREATE INDEX idx_sessions_expires ON user_sessions(expires_at);
