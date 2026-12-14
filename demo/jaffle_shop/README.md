# Customer B: an online shop with dbt on Postgres

[jaffle shop](https://github.com/dbt-labs/jaffle_shop) is dbt Labs' example project (Apache 2.0, see `LICENSE`):
raw customers, orders and payments, staging models, and two reports. DataSentinel plugs into it as it is: dbt keeps
building the tables, and DataSentinel reads dbt's manifest, builds one model at a time through dbt, and checks each table
before anything downstream is built from it (`datasentinel/dbt.py`).

```bash
# Postgres, reachable only from this machine
docker run -d --name datasentinel-pg -e POSTGRES_PASSWORD=datasentinel -e POSTGRES_DB=shop -p 127.0.0.1:5432:5432 postgres:17

# dbt in its own environment (dbt-core 1.13 is the first that installs on Python 3.14)
python -m venv .venv-dbt && .venv-dbt/bin/pip install -r demo/jaffle_shop/requirements.txt
cd demo/jaffle_shop && ../../.venv-dbt/bin/dbt build --profiles-dir . && cd -

.venv/bin/pytest tests/test_dbt.py   # works in its own schema, never touches the demo data
```

`datasentinel.yml` is the contract DataSentinel checks against: every model's and seed's column types, written once by
`dbt.onboard()` while the project was healthy. dbt's own tests (`not_null`, `unique`, `accepted_values`) are added to it
from the manifest.

When a raw table breaks, the fix goes in its staging model: tested by dbt in the `sandbox` target of `profiles.yml`
(reading everything else from the dev target with `--defer`), and after approval written back to the model file as dbt
SQL. `tests/test_dbt.py` walks through it: payments x100, the agent's fix, approval, and the orders report back at the
right revenue.

Found while onboarding:
- dbt's tests pass when payment amounts arrive 100 times too large. DataSentinel's drift checks catch it and keep the
  `orders` and `customers` tables at their last good data.
- Staging models are views, which always read the raw tables live, so they show bad data at once however they are
  paused. Only tables can be held back; making staging models tables would protect them too.
- `stg_payments` turns cents into dollars with `amount / 100` on an integer column, which drops the cents in Postgres
  (1250 cents becomes 12, not 12.50). No payment in this data has cents, so nothing is lost today.
