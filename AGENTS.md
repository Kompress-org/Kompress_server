# Pull requests

- Always set the base of every pull request to `main`, including in submodules. Verify the base before pushing to an existing PR and after opening or updating a PR. Never target a feature branch.
- For dependent changes, add commits to the existing PR targeting `main` or open a separate PR against `main` that includes its prerequisites. Only report work as merged into `main` after verifying it on the remote `main` branch.

## Feature layout

- Keep one feature per directory. Use nested directories when they make the feature easier to navigate.
- Give each standalone Rust feature its own crate.
- Keep the feature's tests, fixtures, and resources in its directory. Limit changes in shared files to the integration points the feature needs.

# Managed table column names

- Incoming API column names are aliases. Resolve them with `catalog::shared::row_data::ColumnNames` and construct a `PhysicalRow` before processing table data.
- Validation lookup keys, enrichment keys, script inputs, links, projections, ledger inputs, and persisted import rows use physical column names. Never use `display_name` to index or mutate an internal row.
- Script, projection, and ledger entry points accept `PhysicalRow`, not an unlabelled row map. `PhysicalRow::from_storage` is only for server-created or decoded storage rows whose keys are already physical; it must never wrap a public request.
- Resolve public input once. Internal calls and staged imports pass the physical row through without converting it back to aliases or feeding it through public-name resolution again.
- Aliases remain valid in public request parsing, metadata describing the public API, response formatting, and diagnostic labels. Keep those labels separate from the physical keys used for computation.
- When changing a boundary, cover renamed aliases, duplicate canonical aliases, unknown names, and physical-looking aliases. Use the same resolver for scripts and row data instead of adding a separate fallback lookup.
- Always use db that is currently active, work only with db that is currently active defined at .env. This is a strict rule to obey to prevent accidental leak of proprietary data

## Blueprint compatibility

- Profile blueprints are durable business assets. Preserve backward compatibility across format changes; a version bump alone must not invalidate older blueprints.
- Migrate unambiguous legacy fields at the import boundary, retain all supplied contents, and keep current semantic validation. Never rewrite original files or silently discard unsupported data.
- When migration is ambiguous, identify the specific field and design a guided transition. Re-exporting from the original application must not be the only recovery path.
- Keep server migrations aligned with the adjacent client's blueprint parser and cover legacy layouts and content preservation with regression tests.

## Multi-tenant static tables

- `journal_books` and `journal_lines` are shared across all profiles (no per-profile view or schema wrapper). Every SQL query, `UPDATE`, `DELETE`, `JOIN`, and subquery (including `EXISTS` reversal checks) touching `journal_books` or `journal_lines` MUST explicitly filter or bind `schema_id` (`relations.schema_id()`). Never query or mutate by row `id` alone.
- Enforced by `server/tests/architecture/test_accounting_tenant_isolation.py`.
