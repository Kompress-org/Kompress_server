# Slovakia ERP simulation architecture

This directory defines a small Slovak/EU ERP demo for the `slovakia_demo` profile.
It is intentionally implemented through the runtime table-definition and table-script
APIs so the same pattern can be adapted to another ERP.

## Scope

The demo company is a Slovak EUR VAT-registered company. It models:

- products, suppliers, customers, warehouses, and Slovak VAT codes;
- purchase orders and purchase-order lines;
- goods receipts and receipt lines;
- sales orders and sales-order lines;
- shipments and shipment lines;
- invoices, payments, accounting journals, and imports as the target ERP design;
- table-definition validation, calculated totals, relationships, idempotent writes, and
  authenticated admin/accountant access.

The activity simulation populates named products, five rotating suppliers, six rotating
customers, purchase/sales orders, China import declarations, receipts, and shipments.
Invoice/payment examples are defined by the ERP model but are not yet populated by
`simulate_activity.sh`. Quantity-ledger posting is also still a follow-up: operational
documents are created, but stock balances are not automatically increased/decreased by
this simulation yet.

## Slovak VAT model

The profile uses EUR and Slovak jurisdiction (`SK`). Tax codes are data, not hardcoded
American-style logic. The seed creates Slovak 23%, 19%, and 5% codes with effective
dates, input/output accounts, and deductible percentages. Each order line stores a
tax-rate snapshot and net/VAT/gross amounts. VAT is rounded half-up to cents, and the
table scripts validate the submitted values.

The China-origin product is still sold by the Slovak company in Slovakia. Its origin
country is useful for supply-chain/import reporting; it does not by itself change the
domestic Slovak sales VAT. A real import declaration would separately calculate import
VAT from the customs base, duty, transport, insurance, and applicable Slovak rate.

## Runtime responsibilities

### Table definitions

`bootstrap_erp.sh` registers the runtime schema. Table definitions own field types,
money currencies and rounding, indexes, required relationships, and public table names.
The important document relationships are:

```text
products  -> order lines -> purchase/sales orders
purchase orders -> receipts -> receipt lines
sales orders -> shipments -> shipment lines
contacts -> purchase/sales orders and invoices
tax codes -> purchase/sales lines and import declarations
warehouses -> orders, receipts, shipments, and stock balances
```

### Steel scripts

The registered scripts enforce behavior that should not be trusted to callers:

- calculated order and invoice totals from related lines;
- VAT and gross amount validation;
- relationship and accounting-field validation;
- quantity-ledger and accounting integration hooks;
- immutable/snapshot-style document calculations where configured.

When a value is calculated by Steel, the caller must submit a value that matches the
script using the configured decimal and money rounding rules.

### Seed data

`seed_demo_data.sh` creates the company, VAT codes, contacts, warehouse, initial product,
stock row, and one basic purchase/sales order example. It is the minimal master-data
starting point.

### Activity data

`simulate_activity.sh` creates ten named products, five supplier companies, six customer
companies, and five dated activity periods from April through August 2026. Each period
rotates suppliers and customers and creates varied purchase quantities and costs, sales
quantities and prices, receipts, and shipments. China-origin products also receive
Slovak import declarations with customs duty, transport, insurance, and import VAT.

## File map

| File | Responsibility |
|---|---|
| `run_simulation.sh` | One-command orchestration of the complete demo setup |
| `erp_auth.sh` | Logs in `admin` and `filipko`, stores protected Bearer tokens |
| `bootstrap_erp.sh` | Creates runtime table definitions and registers Steel scripts |
| `seed_demo_data.sh` | Inserts Slovak company/master/demo records |
| `simulate_activity.sh` | Inserts ten products and five months of operational movement |
| `analytics_graph_queries.md` | Read-only analytics queries and recommended graph types |
| `ERP_ARCHITECTURE.md` | This model, ownership, VAT behavior, and limitations |

## Clean rebuild expectation

On a fresh database/profile, running the scripts in the documented order recreates the
same runtime ERP structure and demo data. The scripts require the server to be running,
`grpcurl`, `jq`, and `sha256sum` to be installed.

The authentication helper automatically registers `admin` with the admin role and
`filipko` with the accountant role on a clean database, using an empty password, then
logs in and stores fresh JWT Bearer tokens. The current scripts are a demo loader, not a
production migration system. The runner resumes an existing profile, and data writes
use stable operation keys derived from their business operation names. A database
created by older versions may still need a one-time reset because those writes used
random keys.
