CREATE INDEX einvoicing_received_import_idx ON e_inbox (schema_id, import_id);

-- The account card uses the most recent reported balance for this connection.
CREATE INDEX einvoicing_deliveries_reported_balance_idx
    ON einvoicing_deliveries (schema_id, channel_id, id DESC)
    WHERE route->'billing'->>'balance' IS NOT NULL AND route->'billing'->>'replayed' = 'false';
