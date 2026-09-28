ALTER TABLE inventory_bindings ALTER COLUMN posting_trigger SET DEFAULT 'quantity_contribution';

UPDATE inventory_bindings
SET posting_trigger = 'row_write', enabled = FALSE, preflight_fingerprint = NULL
WHERE posting_trigger = 'explicit';
