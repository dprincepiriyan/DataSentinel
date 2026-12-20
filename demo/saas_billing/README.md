# Customer C: a subscription software company on BigQuery

A small dbt project: three raw tables (accounts, subscriptions, invoices, loaded as seeds), a staging table for each, and
two reports (`monthly_revenue` for finance, `account_summary` for customer success). The data is made up; contact emails
are marked sensitive in `seeds/schema.yml`, so the agent only ever sees their shape.

BigQuery's free sandbox is enough (no card): it allows load jobs and `CREATE OR REPLACE TABLE`, which is all dbt and
DataSentinel need here. Every model is a table, because DuckDB reads BigQuery through the storage API, which refuses views.

```bash
# once: a Google Cloud project (sandbox), the gcloud CLI, and a login for local tools
gcloud auth application-default login --scopes=https://www.googleapis.com/auth/bigquery,https://www.googleapis.com/auth/cloud-platform
export DS_BQ_PROJECT=your-project-id DATASENTINEL_DBT=$PWD/.venv-dbt/bin/dbt
.venv-dbt/bin/pip install dbt-bigquery

cd demo/saas_billing && ../../.venv-dbt/bin/dbt build --profiles-dir . && cd ../..
python -m datasentinel --pipelines demo/saas_billing --bigquery $DS_BQ_PROJECT --data data/saas_billing
```

`datasentinel.yml` holds each table's column types, written by `dbt.onboard()` while everything was healthy.
