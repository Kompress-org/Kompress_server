# ERP simulation

## Run it

Start the Komp AC server, then from the server directory run:

```bash
bash simulation/run_simulation.sh
```

This performs, in order:

1. runtime table-definition and Steel-script registration;
2. Slovak company, VAT, contacts, warehouse, and starter data import;
3. ten products and five months of varied purchase, receipt, sales, and shipment data.

The profile is `slovakia_demo`. The helper automatically creates/logs in these demo
accounts using only their usernames and stores fresh JWT Bearer tokens:

```bash
admin   -> admin role
filipko -> accountant role
```

For a clean repeat, reset/drop the demo database or profile first. This is not a
destructive reset script.

## Useful commands

```bash
bash -n simulation/run_simulation.sh
bash -n simulation/bootstrap_erp.sh
bash -n simulation/seed_demo_data.sh
bash -n simulation/simulate_activity.sh
```

Use `analytics_graph_queries.md` in the web UI analytics screen. It contains only
read-only PostgreSQL `SELECT` queries and the graph type for each query.

## Configuration

```bash
ERP_AUTH_SERVER=localhost:50051
ERP_ADMIN_PASSWORD=''
ERP_ACCOUNTANT_PASSWORD=''
ERP_TOKEN_DIR=/tmp/komp_ac-erp-tokens
```

The scripts assume `localhost:50051`, profile `slovakia_demo`, and EUR unless these
values are changed in the scripts.
