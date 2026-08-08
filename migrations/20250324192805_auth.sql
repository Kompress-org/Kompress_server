-- Add migration script here

CREATE TABLE roles (
    name TEXT PRIMARY KEY,
    built_in BOOLEAN NOT NULL
);

INSERT INTO roles (name, built_in) VALUES
    ('superadmin', TRUE),
    ('admin', TRUE),
    ('moderator', TRUE),
    ('accountant', TRUE),
    ('viewer', TRUE);

CREATE TABLE IF NOT EXISTS users (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    username VARCHAR(255) NOT NULL UNIQUE,
    email VARCHAR(255) UNIQUE,
    password_hash VARCHAR(255),
    role TEXT NOT NULL DEFAULT 'accountant' REFERENCES roles(name) ON DELETE RESTRICT,
    timezone TEXT NOT NULL DEFAULT 'UTC',
    phone_country TEXT NOT NULL,
    created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT users_phone_country_format CHECK (phone_country ~ '^[A-Z]{2}$')
);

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
