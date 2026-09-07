CREATE TABLE profile_modules (
    scope_name TEXT NOT NULL,
    module_id TEXT NOT NULL,
    PRIMARY KEY (scope_name, module_id)
);

INSERT INTO profile_modules (scope_name, module_id)
SELECT profile.name, module.id
FROM schemas profile
CROSS JOIN (VALUES ('accounting'), ('exchange_rates')) AS module(id)
WHERE profile.name <> 'global';
