# Case study: DataSentinel on BigQuery (customer C)

**The customer:** a subscription software company whose data team runs dbt on BigQuery ([saas billing](../demo/saas_billing/README.md):
raw accounts, subscriptions and invoices, a staging table for each, and two reports, `monthly_revenue` for finance and
`account_summary` for customer success). Contact emails are marked sensitive.

**The question:** the same dbt connector as [customer B](case-study-dbt.md), but a different warehouse with a different SQL
dialect. How much of DataSentinel carries over, and what breaks?

## Onboarding

Nothing new for the team: a `sandbox` target in `profiles.yml` (a second dataset), `dbt.onboard()` while healthy, then
`python -m datasentinel --pipelines demo/saas_billing --bigquery <project>`. It runs on BigQuery's free sandbox, no card.

What had to change inside DataSentinel:

- **Dialect.** DataSentinel reads BigQuery through DuckDB. Each model's compiled BigQuery SQL is translated to DuckDB SQL
  (sqlglot) for checking, and a fix written in DuckDB SQL is translated back to BigQuery when it becomes a model file. The
  round trip isn't always exact (`DATE_TRUNC` on a date can come back as a timestamp); that is why every fix is built by
  dbt itself in the sandbox dataset before anyone is asked to approve it.
- **Views can't be read** through BigQuery's storage API, so every model is a table. Customer B's recommendation became a
  requirement here.
- **One dataset at a time.** Attaching the whole project lists every dataset, and fails if one disappears meanwhile (another
  team's scratch dataset, say). DataSentinel attaches only the datasets it needs.
- **BigQuery lists new tables late.** A table just created by dbt can be missing from the listing for a few seconds. Checks
  wait up to 30 seconds before calling a table missing, so a slow listing is never reported as an incident.
- **Sensitive values** are shaped in SQL before any sample reaches the model (`ana@acme.io` is shown as `xxx@xxxx.xx`).

## Results: 13 breaks a loader could cause

Each break was applied to the raw tables in BigQuery (`eval/dbt_eval.py --customer billing`), each in its own dataset so
four could run side by side. Scored like customer B: "handled right" means fixed with every model back to exactly its data
before the break, or escalated when the data is really gone. Rules only so far; the agent run needs a GPU.

| Break | dbt alone | DataSentinel (rules) |
|---|---|---|
| amount renamed | caught | fixed |
| amount arrives as text | caught | fixed |
| issue time arrives as epoch milliseconds | caught | fixed |
| amount and currency moved into a nested field | caught | fixed |
| subscription status renamed | caught | caught; not fixed |
| amounts x100 | **passed** | caught; not fixed |
| currency in lowercase | caught | caught; not fixed |
| plan in capitals | caught | caught; not fixed |
| duplicated invoices | caught | caught; not fixed |
| currency dropped | caught | escalated |
| 20% of subscription ids null | caught | escalated |
| 80% of invoices missing | **passed** | escalated |
| accounts table empty | **passed** | escalated |

- **dbt alone noticed 10 of 13.** It passed amounts 100 times too large, most invoices disappearing and an empty accounts
  table: its tests check rules on values, not what normal data looks like.
- **DataSentinel noticed 13 of 13 and handled 8 right, with no wrong fix.** The 5 it didn't fix are exactly the kind rules
  can't: they need to reason about values (units, letter case, duplicates) or about a rename too different for the
  rules to match with confidence (`status` to `subscription_status`). On customer B the agent fixed that kind; it hasn't run on BigQuery yet.
- A full health check of the 8 tables takes about 3 minutes, most of it one `dbt build` per model.

## Found on the way

- **A nested field broke a fix twice.** When amount and currency moved into a nested field `money`, the rules found the
  right mapping but quoted `money.amount` as one column name, so the fix failed in the sandbox. Once that was fixed, the
  deploy went through, made the nested shape the raw table's new contract, and then its own checks quoted the column the
  same way, failed, and rolled the deploy back. Both times a safety layer stopped it (the sandbox, then the rollback), and
  no bad data reached a report. The root cause, one shared way of naming nested columns, is now fixed in one place.
- **BigQuery's free sandbox refuses row updates** (no DML), so every break and every fix is a whole-table rebuild
  (`CREATE OR REPLACE TABLE`). That is also how dbt materialises tables, so nothing in DataSentinel had to work around it.
- **A crashed test run leaves datasets behind** in the customer's project. The evaluation now drops its dataset even when
  setup fails: a monitor should leave no mess in a customer's warehouse.

## What would come next with this customer

Run the agent on the 5 value-level breaks (it needs a GPU and BigQuery credentials on it), and agree with the team which
fixes they would accept without a person, such as removing exact duplicate invoices.
