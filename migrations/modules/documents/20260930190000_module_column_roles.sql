ALTER TABLE document_template_bindings
    DROP CONSTRAINT document_template_bindings_accounting_role_check;
ALTER TABLE document_template_bindings RENAME COLUMN accounting_role TO module_role;
UPDATE document_template_bindings
SET module_role = 'accounting:' || module_role
WHERE module_role IS NOT NULL;
