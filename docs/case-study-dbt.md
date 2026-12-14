# Case study: DataSentinel on a dbt project (customer B)

**The customer:** an online shop whose data team runs dbt on Postgres ([jaffle shop](../demo/jaffle_shop/README.md),
dbt Labs' example project: raw customers, orders and payments, three staging models and two reports, 20 dbt tests).

**The question:** dbt already tests its models. What does DataSentinel add, and can it fix things the dbt way?

## Onboarding

DataSentinel works alongside dbt instead of replacing it. Pointing it at the project took three things:

1. **A `sandbox` target** in the team's `profiles.yml`, a second schema where fixes are tested. Teams already keep dev and CI
   targets, so this is a familiar change.
2. **`dbt.onboard()`** while the project is healthy: it writes `datasentinel.yml` with today's column types of every model
   and raw table, for the team to review like any config. dbt's own tests are read from the manifest on top.
3. **The worker**: `python -m datasentinel --pipelines <dbt project> --postgres <connection string>`.

DataSentinel reads the warehouse read-only (any write is refused) and builds models one at a time through dbt, checking
each table before anything downstream is built. Once the integration existed, onboarding the project took minutes.

## Results: 12 breaks a loader could cause

Each break was applied to the raw tables in Postgres (`eval/dbt_eval.py`), in its own schema. "dbt alone" is the team's
`dbt build` on the broken data; "handled right" means fixed with every model back to exactly its data before the break,
or escalated when the data is really gone. The agent is `qwen3:14b`, run after the rules.

| Break | dbt alone | DataSentinel |
|---|---|---|
| amount renamed | caught | fixed (rules) |
| status renamed | caught | fixed (rules) |
| amount arrives as text | caught | fixed (rules) |
| order date arrives as text | **passed** | fixed (rules) |
| payment amounts x100 | **passed** | caught; not fixed (agent hit its 15-minute limit on a slow T4 GPU) |
| payment method in capitals | caught | fixed (agent) |
| order status in capitals | caught | fixed (agent) |
| duplicated payments | caught | caught; escalated (the agent wouldn't drop records) |
| payment method dropped | caught | escalated |
| 20% of order ids missing | caught | escalated |
| 80% of payments missing | caught | escalated |
| customers table empty | caught | escalated |

- **dbt alone noticed 10 of 12.** It passed amounts 100 times too large and dates arriving as text: its tests check
  values against rules, not against what normal data looks like, and don't check types.
- **DataSentinel noticed 12 of 12 and handled 10 right** (rules alone: 8), with **no wrong fix**. While the payments were
  wrong, the `orders` and `customers` reports kept their last good data instead of showing 100 times the revenue.
- Fixes go where a dbt team would put them: the staging model, rewritten as dbt SQL with `ref()`, tested by dbt in the
  sandbox target, approved, then written to the model file with a version to roll back to.

## Found on the way

- **A deadlock between DuckDB and dbt.** DuckDB left its Postgres transaction open after reading a table, and dbt waited
  forever to rebuild it. Postgres now ends any idle DataSentinel session after a second: a monitor must never block its
  customer.
- **Views can't be held back.** Staging models are views, so they read the raw tables live and show bad data at once,
  paused or not. Only tables are protected. Recommendation: materialise staging models as tables.
- **A latent bug in the customer's code.** `stg_payments` divides integer cents by 100, which drops the cents in
  Postgres (1250 becomes 12, not 12.50). No payment in today's data has cents, so nothing is lost yet.
- **dbt commits its own tables,** so a failed recovery can't be undone in the warehouse the way DataSentinel's own
  pipelines are; the model file, the contract and the drift history are rolled back.

## What would come next with this customer

Re-run the agent on a faster GPU (the x100 miss was a time limit), decide with the team whether removing exact duplicate
rows is an acceptable fix, and materialise the staging models as tables.
