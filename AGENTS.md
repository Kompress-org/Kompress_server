# Managed table column names

- Incoming API column names are aliases. Resolve them with `catalog::shared::row_data::ColumnNames` and construct a `PhysicalRow` before processing table data.
- Validation lookup keys, enrichment keys, script inputs, links, projections, ledger inputs, and persisted import rows use physical column names. Never use `display_name` to index or mutate an internal row.
- Script, projection, and ledger entry points accept `PhysicalRow`, not an unlabelled row map. `PhysicalRow::from_storage` is only for server-created or decoded storage rows whose keys are already physical; it must never wrap a public request.
- Resolve public input once. Internal calls and staged imports pass the physical row through without converting it back to aliases or feeding it through public-name resolution again.
- Aliases remain valid in public request parsing, metadata describing the public API, response formatting, and diagnostic labels. Keep those labels separate from the physical keys used for computation.
- When changing a boundary, cover renamed aliases, duplicate canonical aliases, unknown names, and physical-looking aliases. Use the same resolver for scripts and row data instead of adding a separate fallback lookup.
- Always use db that is currently active, work only with db that is currently active defined at .env. This is a strict rule to obey to prevent accidental leak of proprietary data
