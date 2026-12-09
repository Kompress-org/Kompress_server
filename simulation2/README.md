# Production-style ERP simulation2

`simulation2` is a larger, independent ERP fixture for exercising the table,
accounting, linked-record, document snapshot, and Typst invoice paths. It
defaults to the `slovakia_production_demo` profile and a separate token
directory.

Select `documents_typst` for the fixture profile before running the document
steps (alongside its accounting/exchange-rate selections). The scripts use the
generic document-template RPCs and save profile-local drafts; they do not finalize
documents.

With the server running on `localhost:50051`, run from `server/`:

```bash
bash simulation2/run_simulation.sh
```

The run creates randomized production-like rows for accounts, customers,
suppliers, products, warehouses, employees, sales and purchase orders,
inventory movements, payments, balanced journal entries, sales invoices, and
invoice lines.
Every dynamic table receives between 50 and 300 rows. The exact
counts and values are derived from a seed, so tables vary in size while a run
can be reproduced:

```bash
ERP_RANDOM_SEED=acceptance-2026 bash simulation2/run_simulation.sh
```

The default seed is `simulation2-production-v1`. Keep `ERP_RANDOM_SEED`
unchanged when resuming a partial load. A populated profile deliberately rejects a different seed,
because mixing fixtures would make link IDs and expected counts unreliable.

Ledger accounts must be hierarchical, never a flat list of roots. The
`account` field holds a slash-delimited root-to-leaf path (for example
`201/10/100`), so seeded accounts need real structure: a numbered root, at
least one numbered branch below it, and numbered leaves below the branch
(`root/branch/leaf`). Journal and invoice rows must link to leaf accounts;
roots and branches exist only as ancestors. A flat set of single-segment
accounts is rejected in review because it exercises none of the hierarchy
machinery (path building, ancestry resolution, roll-up balances).

The fixture also registers `invoice.typ` and `purchase_invoice.typ` as global,
immutable Typst templates. It applies administrator-reviewed field mappings to
separate sales- and purchase-invoice table families, imports linked invoice
data, and saves one versioned document JSON snapshot per invoice. The GUI
can render those snapshots through each template's `kompress_render(data)`
function.

Useful overrides:

```bash
ERP_PROFILE=erp_acceptance \
ERP_RANDOM_SEED=ci-run-42 \
ERP_AUTH_SERVER=localhost:50051 \
bash simulation2/run_simulation.sh
```

`grpcurl`, `jq`, `awk`, and `cksum` must be available. Scripts are restartable:
completed tables and documents are skipped, empty dependency phases are loaded,
and unexpected partial counts fail with a message rather than silently adding
duplicates. The existing `filipko` account is reused without changing its
credentials; profile-scoped read/import permissions are added to its
`accountant` role.

Its default profile is `slovakia_production_demo`.
