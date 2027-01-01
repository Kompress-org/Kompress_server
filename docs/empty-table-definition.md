# Replacing an empty table definition

`PutTableDefinitionRequest.replacement` supplies the complete desired list of
user columns in catalog ordinal order. For existing columns A, B, C with IDs
101, 102, 103, this protobuf JSON request inserts X between A and B:

```json
{
  "profileName": "example",
  "tableName": "orders",
  "newTableName": "orders",
  "expectedTableRevision": "7",
  "replacement": {
    "columns": [
      { "existingColumnId": "101" },
      { "newColumn": { "name": "X", "fieldType": "text" } },
      { "existingColumnId": "102" },
      { "existingColumnId": "103" }
    ]
  }
}
```

Use the current table revision and column IDs from the catalog. Existing IDs
retain their aliases, physical names, settings, and dependencies. Generated
companions follow their parent automatically; do not list them separately.
New columns use the existing column-addition validation, including generated
columns and stored linked values. `addIndexes` and `generatedAliases` apply to
these new columns. Do not combine `replacement` with `addColumns` or
`removeColumnIds`.

Omitting an existing column requests its removal. To change a column's type,
omit its existing ID and supply a new column definition at the desired position.
This creates a new column identity and settings; it does not transfer the old
column's dependencies. Removal guards apply even if the replacement uses the
same alias or type. Referenced columns require a compatible replacement and
explicitly redirected dependencies before the original can be removed. Managed
columns and scripted tables retain their existing removal restrictions.

The server locks the table and checks that it has no physical rows, including
soft-deleted rows, before editing it. It checks the expected revision under the
same transaction. A refusal rolls back the entire request, including additions,
removals, metadata changes, and an optional table rename.

Reordering updates `table_definition_columns.ordinal` and the ordered
`table_definitions.columns` list in the same transaction. Each retained column's
ID, physical name, display alias, canonical alias, and settings remain together.
For A, B, C → A, X, B, C, X is appended using the existing addition operation,
then the catalog ordinals become A=1, X=2, B=3, C=4. Existing PostgreSQL column
positions do not change; no retained columns, indexes, or constraints are rebuilt.

Ordinal changes therefore leave views and foreign keys attached to their existing
columns. Actual column removals still use the existing dependency guards.

In `client-gui2`, open Table settings → Physical structure to prepare and save
this replacement list. The section is editable only while the table is empty.

## Verification

The regression tests are in `tests/table_definition/put_table_definition_test.rs`.
With the repository's existing test environment and cached build configuration,
run:

```sh
cargo test -p server --test mod table_definition::put_table_definition_test::replacement_
```

They cover catalog ordinal changes with unchanged `pg_attribute` positions,
alias/identity preservation, incoming and outgoing foreign keys, indexes and
constraints, type replacement, generated companions, invalid requests, dependent
views, stale revisions, nonempty tables, and rollback.
