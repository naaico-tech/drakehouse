# `shop` — Sample dbt Project

A minimal synthetic dbt project used by Limnos's smoke tests and local examples. Because the dbt worker supplies the `limnos` profile and target schema at runtime, `dbt_project.yml` contains no database hostnames or credentials.

## Structure

- **`dbt_project.yml`** — Project configuration (`name: shop`, `profile: limnos`).
- **`seeds/raw_orders.csv`** — Sample raw order records loaded by `dbt seed`.
- **`models/stg_orders.sql`** — Staging model cleaning and typing `raw_orders`.
- **`models/customer_totals.sql`** — Downstream aggregation model computing per-customer order totals.
- **`models/schema.yml`** — Model and column documentation/tests.

## How Limnos Tests Use It

- **`make worker-smoke`** — Serves `examples/shop` over Git (including generated `broken` and `slow` branches) to verify worker execution, failure handling, and timeouts.
- **`make control-smoke`** — Registers `examples/shop` as a project in the control plane and triggers scheduled/manual runs.
- **`make dbt-gateway-smoke`** — Builds `examples/shop` directly against the gateway from outside the Compose stack.
