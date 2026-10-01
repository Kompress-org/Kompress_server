ALTER TABLE inventory_accounting_rules ADD COLUMN IF NOT EXISTS deleted BOOLEAN NOT NULL DEFAULT FALSE;

UPDATE table_storage_bindings binding
SET owner_module = 'accounting'
FROM table_definitions definition
WHERE definition.id = binding.table_definition_id
  AND binding.owner_module = 'inventory_valuation'
  AND definition.canonical_table_name IN (
      'inventory_accounting_rules', 'inventory_accounting_rule_revisions',
      'inventory_accounting_obligations', 'inventory_recognition_runs', 'inventory_recognition_items'
  );
