# DataSentinel: Architecture & Workflow

An autonomous platform that watches data pipelines, detects schema and data quality problems, finds the root cause, proposes and tests a fix, gets approval when needed, deploys it, and re-runs the affected workflows.

## 1. Design principles

- **One process to start.** A Python service with a scheduler, an API and a worker loop. No Kafka, Airflow or Kubernetes until a real need appears.
- **The agent decides, the code enforces the limits.** An LLM agent (a free local model) investigates incidents and writes fixes by calling tools. Deterministic code owns the safety limits: the agent can only change pipeline YAML or SQL, every patch must pass the sandbox, and policy decides when a human must approve.
- **Measured, not claimed.** A suite of broken-pipeline scenarios scores the agent on diagnosis accuracy, fix rate, attempts and false "fixed" claims.
- **Never let bad data spread.** When an upstream pipeline fails a check, its downstream pipelines are paused (circuit breaker) and the bad batch is quarantined, not loaded.
- **Every fix is reversible.** Pipeline definitions are versioned. A deploy is a new version, and a rollback goes back to the previous one.
- **Humans approve risky changes.** A policy decides when a fix can auto-deploy and when it needs a person.

## 2. Tech stack

| Concern | Choice | Why |
|---|---|---|
| Language | Python 3.12 | Data ecosystem |
| Warehouse (demo) | DuckDB | Embedded, fast SQL, easy sandbox copies |
| Platform state | SQLite (stdlib `sqlite3`) | Incidents, runs, versions, audit log. Swap to Postgres later |
| API + approval UI | FastAPI + one small HTML page | Approvals, incidents, lineage view |
| SQL parsing / lineage | `sqlglot` | Column-level lineage from transform SQL |
| Scheduling | Simple asyncio loop | Cron-like intervals per pipeline |
| Agent model | Local open model via Ollama (free), through its OpenAI-compatible API (`openai` SDK) | No API cost. The same code works with any OpenAI-compatible endpoint by changing `LLM_BASE_URL` and `LLM_MODEL` |
| Tests | `pytest` | |

## 3. Components

```
                ┌──────────────────────────────────────────────────────────┐
                │                    Pipeline Registry                     │
                │  pipelines/*.yaml: source, contract, transform SQL,      │
                │  target, depends_on, owner, criticality                  │
                └───────────────┬──────────────────────────┬───────────────┘
                                │                          │
                         ┌──────▼──────┐            ┌──────▼──────┐
   Sources ────────────▶ │   Runner    │──────────▶ │   Lineage   │
   (DBs, APIs,           │ extract →   │            │   Graph     │
    payments, WMS)       │ check →     │            │ (tables +   │
                         │ transform → │            │  columns)   │
                         │ load        │            └──────┬──────┘
                         └──────┬──────┘                   │
                                │ run results              │ impact
                         ┌──────▼──────┐                   │
                         │  Detector   │  schema drift,    │
                         │             │  quality checks   │
                         └──────┬──────┘                   │
                                │ violation                │
                    ┌───────────▼───────────────────────────▼─────────┐
                    │              Incident Orchestrator              │
                    │   (state machine, one incident per root event)  │
                    └───────────────────────┬─────────────────────────┘
                                            │ starts
                    ┌───────────────────────▼─────────────────────────┐
                    │                 Remediation Agent               │
                    │   LLM tool-use loop: observe → hypothesize →    │
                    │   patch → sandbox → revise (step + token budget)│
                    └───────────────────────┬─────────────────────────┘
                                            │ calls tools
   ┌──────────────┬──────────────┬──────────┴───┬──────────────┬──────────────┐
   │ Investigate  │   Lineage    │ Patch +      │  Approval    │ Deploy /     │
   │ schema diff, │   impact,    │ Sandbox      │  Gate        │ Recover /    │
   │ samples, SQL,│   columns    │ (guardrail:  │  (policy,    │ Validate /   │
   │ run history  │              │  must pass)  │  human)      │ Rollback     │
   └──────────────┴──────────────┴──────────────┴──────────────┴──────────────┘
         All tool calls and agent reasoning go to the Audit Log (SQLite)
                     and are shown live in the incident UI.
```

### 3.1 Pipeline Registry
Each pipeline is a YAML file:

```yaml
id: orders_enriched
source: { type: rest_api, url: http://localhost:9000/orders }
contract:                       # expected schema (DuckDB types) + quality rules
  columns:
    order_id:    { type: VARCHAR, unique: true, not_null: true }
    customer_id: { type: VARCHAR, not_null: true }
    status:      { type: VARCHAR, accepted: [placed, shipped, delivered, cancelled] }
    amount:      { type: DOUBLE, min: 0 }
    created_at:  { type: TIMESTAMP, not_null: true }
transform: |                    # SQL inline; raw pipelines default to SELECT * FROM source
  SELECT ... FROM staging.orders ...
target: analytics.orders_enriched
depends_on: [customers_clean]
owner: data-team
criticality: high               # high → always needs human approval
```

Versions are stored in SQLite (`pipeline_versions`) when they change, so every deploy can be rolled back. Files are reloaded every cycle. If one is broken, the worker reports it and keeps running the last good set; approved fixes wait until the files are valid.

### 3.2 Connectors
Each extract lands one batch as a file under `data/landing/<pipeline>/<run_id>` (JSON for APIs, Parquet for databases). Each pipeline's newest good and newest failed batch are kept for the fixers, the sandbox and replays; older ones are deleted.
`rest_api` covers the e-commerce, payments, external and WMS APIs. `duckdb` stands in for the customer database; Postgres would attach the same way. `file` reads a Parquet, CSV or JSON file that a partner drops at a local path or a URL; the NYC taxi replay uses it. A **dbt project** (`dbt.py`) is handled differently: dbt keeps building the tables, and DataSentinel reads dbt's manifest (models, seeds, dependencies, dbt tests as contract rules), builds one model at a time through dbt in dependency order, and runs its checks on each table through DuckDB with the customer's Postgres attached read-only, before anything downstream is built. Paused models are not built. Column types come from `datasentinel.yml` in the dbt project, written once while it is healthy. Postgres ends any transaction DuckDB leaves idle after a second, so DataSentinel can never hold a lock dbt waits on. When a raw table breaks, the fix goes in the models that read it (all of them, in one fix), the way dbt teams clean raw data: the agent or rules write its SQL, dbt builds it and everything downstream into the profile's `sandbox` target (reading the rest from production with `--defer`), and DataSentinel checks those tables against production history. On approval the model file is rewritten (as dbt SQL with `ref()`, its `config()` blocks kept; incremental models are refused, because their logic is lost in compiled SQL), the raw table's new shape becomes its contract, and the chain is rebuilt through dbt; if anything fails, the model file, the contract and the drift history go back as they were. dbt commits its own tables, so a failed dbt recovery can't be undone in the warehouse the way a DuckDB one is: those tables keep the output of the tried fix until the next good run.

### 3.3 Runner
For each pipeline: **extract → transform into a temp table → snapshot schema + run checks → load**.
Checks run on the output, so they cover both a raw batch and a transform's result. If any check fails, the output goes to `quarantine.<pipeline>` instead of the target, the run is marked failed with a readable reason, and everything downstream is skipped. The target keeps its last good data.

### 3.4 Detector
- **Schema drift:** compares the output schema with the contract or, for pipelines without one, with the last good run's schema. Nested JSON is flattened (`order.id`), so a restructure shows as removed and added fields. Removed or retyped columns fail; added columns are recorded but allowed. Pairing removed and added fields into likely renames is left to the agent.
- **Data quality** (from the contract): `not_null`, `unique`, `min`, `accepted` values per column, and `unique: [columns]` for rows that are only unique by several columns together (inventory: product and warehouse). Every pipeline must also produce at least one row.
- **Drift against history** (automatic): row count must stay within 0.5–2× of the median of the last 7 good runs or of the last good run (after a collapse the median lags behind a steady recovery), each numeric contract column's mean within ⅓–3× of that median, give or take two standard errors (so chance in a small table raises no alarm; an average that rests on a few rows gets no such allowance, because one corrupt value looks the same), and each date column's average within a year of the last good run's (dates move forward, so a median of runs would lag behind on pipelines that run rarely). This catches silent problems such as amounts suddenly in cents. Some drift is real, such as traffic collapsing in a lockdown. When only drift checks failed, a person can accept the escalated incident's data as the new normal in the UI: the worker loads it, and the drift checks of that pipeline and everything downstream compare only with runs from then on (`acceptances`, `drift_resets`). A schema break can't be accepted; it needs a fix.
- Every run stores its schema snapshot and all check results, which later become the agent's evidence.
- Contracts are on the 9 raw sources (the system boundary) and `fct_orders`. Every other pipeline gets the schema, row count and volume checks automatically.
- Freshness checks are skipped for now because the demo data is fixed in time.

### 3.5 Lineage Graph, impact report and circuit breaker
- **Pipeline level** comes from `depends_on`. The registry refuses a pipeline whose SQL reads tables its `depends_on` doesn't provide, because the circuit breaker relies on that list being right.
- **Column level** comes from `sqlglot`, using the warehouse's current schema. Each output column maps to the source columns it is computed from. Columns used only to filter or join (WHERE, JOIN, GROUP BY) feed every output column, because breaking them changes which rows exist.
- **Impact report**, built when a pipeline fails: the downstream pipelines (with owner and criticality), the columns at risk, and the teams to notify. If the failure points at specific columns (a removed column, a null spike), only columns derived from them are at risk. Table-level failures (row count, volume, duplicates, a crash) put every column derived from the table at risk. Pipelines whose lineage can't be worked out yet (target never built) are listed as `lineage_unknown`.
- **Circuit breaker:** a failure opens a breaker on the root pipeline and saves the impact report. Every downstream pipeline is then **paused** (not run, so neither bad nor stale data spreads), across cycles, until the root succeeds again. When the root succeeds, its breaker closes and the downstream pipelines run in the same cycle. The root keeps retrying every cycle. When a fix is deployed, the deployer coordinates the recovery instead (3.11).

### 3.6 Incident Orchestrator
Groups violations from the same root event into one incident (for example, 12 failing pipelines caused by 1 API change) and drives it through the state machine (section 4). The worker hands the fixer one incident per cycle, so healthy pipelines and approvals are not kept waiting while the agent works through several.

### 3.7 Remediation Agent
An LLM tool-use loop that owns an incident from `IMPACT_ASSESSED` until it requests approval, or gives up and escalates.

**Loop:** observe (call investigation tools) → write down a hypothesis → propose a patch → run it in the sandbox → read the failures → revise. It stops when the sandbox passes and it calls `submit_fix`, or calls `escalate` with a reason, or hits its budget (15 model calls, 6 sandbox runs, 80k tokens, 15 minutes). Running out of budget escalates.

The first message is a **briefing**: the incident (failed checks, error, impact summary), whether the pipeline's SQL changed since its last good run (and the SQL that worked, if so), its definition, its schema diff, and **column profiles** of the last good data, the failed data and the input tables. Values 100 times larger, or `inr` next to `INR`, are then visible before the first tool call.

**Sensitive data.** A contract can mark a column `sensitive: true` (the demo marks customer names and emails). In everything the agent sees, profiles, samples and its own test output, such a column shows only its shape: `Asha.Rao@mail.com` becomes `Xxxx.Xxx@xxxx.xxx`. Capitals, cut-off codes or a number where a date belongs stay visible, identities don't. Copies for `query_sample` are shaped before the model's SQL runs, so an alias or `upper()` can't get around it. Any email address left in a tool result is replaced with `[email]`, in case no contract marked it. Columns are matched by name across the root and what it reads, so a sensitive column renamed further down isn't covered. A hosted model would see only what a local one does; the default is still a local model, so nothing leaves the machine.

**Tools** (`agent.py` holds the JSON schemas, over the functions in `tools.py`):

| Tool | Does | Side effects |
|---|---|---|
| `get_pipeline(pipeline)` | Definition: source, depends_on, target, contract, transform SQL | none |
| `get_schema_diff(pipeline)` | Expected (contract or last good run) vs. observed schema of the latest run. For a raw pipeline that is the landed batch, so it works even when the SQL crashed on it. When a date arrives as a number it adds `convert`: the exact SQL back to the contract's type, with the unit (seconds, milliseconds, microseconds) read from the data | none |
| `query_sample(sql)` | One read-only SELECT on copies: `quarantined`, `last_good` and all upstream tables (20 rows max) | none (locked copy) |
| `run_sandbox(transform, also)` | Validates the SQL as a patch (`also`: new SQL for the other readers of a broken dbt raw table; only offered when there are any, because small models fill it with junk otherwise), runs it and everything downstream on copies, returns a numbered attempt: either "passed", or what failed plus a profile of the output it produced, the columns whose values differ from the last good data (codes cut short, capitals), and a hint when a column only needs a cast | none (isolated) |
| `submit_fix(attempt, cause, confidence, explanation)` | Accepted only if that attempt **passed** the sandbox. The model never retypes the patch | moves incident to `TESTED` |
| `escalate(reason, cause)` | Hands the incident to a human with the agent's findings | moves incident to `ESCALATED` |

A bad call (unknown tool, malformed JSON, wrong arguments, unsafe SQL) is returned to the model as an error it can correct. It doesn't crash the loop. Small models sometimes write a call as text (`submit_fix(attempt=1, ...)`), so a reply that is exactly one such call is parsed, never evaluated, and treated like any other call. Every model turn and tool call is stored in `agent_steps` with its input, output, reasoning and tokens.

The agent cannot deploy. Deploying happens only after the Approval Gate.

**Structured output:** `submit_fix` requires `cause` to be one of `schema_change`, `source_outage`, `bad_values`, `volume_anomaly`, `transform_error`, plus a confidence score and a short explanation for the reviewer.

**Model:** a 7–8B open model with tool-calling support running locally in Ollama (default `qwen3:8b`). `llm.py` is the only file that talks to the model, through the OpenAI-compatible chat API, so switching to another model or a free hosted tier is a config change (`LLM_BASE_URL`, `LLM_MODEL`).

Small models make more mistakes, so the design leans on its guardrails: narrow tools with clear schemas, short tool outputs (row-limited samples, compact diffs), sandbox feedback the agent can act on, and a hard step budget. The evaluation measures how well this works rather than assuming it.

**Baseline and hybrid:** a small rule-based fixer handles renames and type casts. It's the comparison in the evaluation, and the fallback when no model is running (`python -m datasentinel --fixer rules`, or automatically when the model endpoint is unreachable). By default the worker runs **the rules first and hands the agent whatever they can't fix** (`--fixer hybrid`): the rules are instant and never shipped a wrong fix, and on generated scenarios the combination beat both (section 8). A fix keeps the label of whoever wrote it, so an agent fix still always needs a person.

### 3.8 Patches
A patch is data, never code: `{"pipeline": <id>, "transform": <SQL>}`, a new transform for the incident's root pipeline. A raw pipeline's transform reads its landed batch as `source`, so an API change is fixed by mapping the new shape back to the contract (for example `SELECT source."order"."id" AS order_id, ... FROM source`). Patches may come from an LLM, so `patches.py` treats them as untrusted:
- only the incident's own pipeline and, with `also`, pipelines downstream of the failure can be changed, and only their transforms. All changes are tested, approved, deployed and rolled back together, and a fix to more than one pipeline always needs a person. The contract can't be changed, so the fix has to make the data fit the contract, not the other way round,
- the SQL must parse with `sqlglot` and be a single `SELECT`,
- it may read only its declared inputs, `source` (raw pipelines) and its own CTEs. That blocks table functions (`read_text`, `query`, `glob`) and file paths used as tables,
- functions that read the environment or files (`getenv`, `read_*`, ...) are refused,
- on a raw pipeline, filling gaps with a constant or adding a constant column is refused: a fix may reshape source data, never make it up,
- `TRY_CAST` and other `TRY` functions are refused there too: they turn values they can't convert into empty ones without an error.

### 3.9 Sandbox Tester
Copies the inputs (the quarantined batch for a raw pipeline, plus the warehouse tables the chain reads) into an in-memory DuckDB with **external access switched off, limited memory, 60 seconds per pipeline, and the configuration locked**. Then it runs the patched pipeline **and every pipeline downstream of it**, in order, with all their checks: contracts, schema against the last good run, and row count and mean drift against history. It passes only if the whole chain passes. Pipelines further down that already have their own open incident are left out, together with everything after them: they fail whatever this fix does. That catches a fix that makes the root look fine but breaks a report three steps down.

It stops at the first failing pipeline and reports exactly what failed, so the fixer can correct the patch on the next attempt. Every attempt is stored in `fixes`. The warehouse is never touched.

For a raw pipeline, the output must also contain at least as many rows as the batch has different records. Deleting the bad records would pass every check, so it has to be ruled out separately. Removing exact duplicates is allowed. A column that keeps its name may not have more empty values than in the batch.

### 3.10 Approval Gate
Policy (`deploy.approval_reasons`, in code, not up to the agent). A human must approve when any of these is true:
- the AI agent wrote the fix. Its own confidence is no guide: in real runs it was 0.95 or 1 for right and wrong fixes alike,
- the pipeline **or anything downstream of it** is `criticality: high`,
- confidence is below 0.9,
- the SQL does more than rename or cast columns (filters, joins, arithmetic, constants).

Otherwise the policy approves it, and that is recorded the same way. The reviewer sees the SQL diff, the reasons approval is needed, the sandbox results, the impact and the agent's trace.

**UI (`api.py`, `ui.html`):** reads the platform state and records decisions, nothing else. The worker picks a decision up within a second and is the only process that touches the warehouse. Each fix gets one decision. Every reviewer signs in (HTTP Basic; passwords stored as salted scrypt hashes in `data/users`, added with `python -m datasentinel.api adduser NAME`), and each decision is recorded under the signed-in name, not a typed one. It answers only to the host names in `DATASENTINEL_HOSTS` (localhost by default) and refuses requests from other websites. Beyond localhost, serve it over HTTPS, since Basic sign-in sends the password with every request.

### 3.11 Deployer + Recovery Coordinator
1. **Check again.** A fix may have waited hours. If the pipeline was edited since the test, or the fix no longer passes the sandbox on the latest failed batch, the incident is escalated instead.
2. **Deploy.** The pipeline's YAML file is replaced atomically and recorded as a new version, with who approved it.
3. **Recover.** The quarantined batch is replayed through the fixed pipeline, then every downstream pipeline runs in order, all in **one warehouse transaction**. Tables are fully refreshed, so the latest batch is enough. Pipelines also held back by another open incident stay paused until that one recovers. If the fixed pipeline itself is downstream of an open incident, the deploy waits.
4. The circuit breaker closes.

### 3.12 Post-deploy Validator
Every pipeline in the recovery run goes through its normal contract, quality and drift checks before the transaction commits. If one fails, the transaction is undone, the previous YAML version is restored, those runs are marked `rolled_back` so they don't count as good history, and the incident is escalated. If the platform stops half-way, the same rollback happens at the next start, before any pipeline runs.

## 4. Incident lifecycle

```
DETECTED → IMPACT_ASSESSED → REMEDIATING → TESTED
   → (AWAITING_APPROVAL) → DEPLOYED → RECOVERING → VALIDATED → RESOLVED

failure paths:
  fixer calls escalate, runs out of budget or crashes → ESCALATED
  approval rejected, or the fix went stale .......... → ESCALATED
  recovery fails or is interrupted .. → ROLLED_BACK → ESCALATED
  ESCALATED, only drift failed, a person accepts the data → RESOLVED
  root pipeline succeeds again on its own → RESOLVED
```

An incident opens for every circuit breaker. `incidents.py` only allows the transitions above. Diagnosis and each patch attempt are recorded in the incident's `fixes` and events rather than being separate states. `submit_fix` and `escalate` refuse to act unless the incident is `REMEDIATING`. Each transition is a row in `incident_events`, which gives the audit trail.

**Rules baseline (`rules_fixer.py`):** diagnoses the cause from the failed checks. Then, for schema changes on raw pipelines with a contract, it maps each missing contract column to the new field with the same type and the most similar name (`amount` ← `total_amount`, `order_id` ← `order.id`), or casts a retyped column back (a date sent as seconds, milliseconds or microseconds → `TIMESTAMP`). It runs the patch through the same sandbox and `submit_fix` the agent will use. Everything else is escalated with its diagnosis, or in hybrid mode handed to the agent.

## 5. End-to-end workflow: the "API changed its response" scenario

1. **Detect.** The `orders` API now returns `{"order": {"id":…, "total_amount":…}}` instead of a flat `{"order_id":…, "amount":…}`. The Runner's schema snapshot differs from the contract, and the Detector raises `schema_drift` on `orders_raw`. The batch is quarantined.
2. **Identify affected pipelines.** The Lineage Graph returns every pipeline downstream of `orders_raw` (for example `orders_enriched`, `daily_revenue`, `customer_ltv`). The circuit breaker pauses them.
3. **Trace dependencies.** Column-level lineage shows that `amount` feeds `daily_revenue.revenue` and `customer_ltv.ltv`, so the impact report lists the dashboards and tables at risk.
4. **Determine the cause.** The agent calls `get_schema_diff` (flat columns missing, a new nested `order` object), then `query_sample` to compare `order.total_amount` with the last good `amount` (same type, similar distribution). Hypothesis: `schema_change` at the source, fields moved under `order.*`, `amount` renamed.
5. **Propose a correction.** The agent writes a patch to the `orders_raw` extract that maps `order.id → order_id` and `order.total_amount → amount`.
6. **Test on sample data.** First `run_sandbox` attempt: it fails because `created_at` is now an epoch integer. The agent reads the report, adds a `to_timestamp` cast, and the second attempt passes. It calls `submit_fix` with confidence 0.92.
7. **Approval.** `orders_raw` is `criticality: high`, so a request appears in the UI with the diff, test results and impact. A human approves.
8. **Deploy.** A new version of the pipeline is activated, and the old one is kept for rollback.
9. **Recover and validate downstream.** The quarantined batches are reprocessed, the downstream pipelines run in order, and the Post-deploy Validator checks every touched table. The incident moves to `RESOLVED`. On failure, it rolls back automatically.

## 6. Data model (SQLite)

| Table | Holds |
|---|---|
| `pipeline_versions` | id, version, yaml, active, created_at, created_by |
| `runs` | pipeline, version, status, rows, started/ended, error |
| `schema_snapshots` | pipeline, run_id, schema_json |
| `check_results` | run_id, check, passed, observed, expected |
| `breakers` | root_pipeline, run_id, reason, impact_json, opened_at, closed_at |
| `incidents` | id, breaker_id, state, root_pipeline, cause, confidence, explanation |
| `incident_events` | incident_id, from_state, to_state, detail_json, at |
| `agent_steps` | incident_id, step, tool, input_json, output_json, reasoning, tokens, at |
| `fixes` | incident_id, attempt, patch, source (agent/rules), sandbox_report, passed, submitted |
| `approvals` | fix_id, base_version, reasons, decision, decided_by, comment, requested_at, decided_at |
| `acceptances` | incident_id, pipeline, run_id, decided_by, requested_at, done_at, result |
| `drift_resets` | pipeline, after_run, incident_id |

## 7. Repository layout

```
datasentinel/
  registry.py      # load + version pipeline YAML
  connectors.py    # rest_api, file, duckdb (database); lands batches as files
  dbt.py           # a dbt project as pipelines: manifest, contracts, one model at a time through dbt
  runner.py        # extract → check → transform → load, quarantine
  detector.py      # schema drift + quality checks
  lineage.py       # pipeline + column lineage (sqlglot), impact report
  incidents.py     # state machine + orchestration
  agent.py         # tool-use loop, budgets, stop conditions
  tools.py         # tool functions + JSON schemas
  rules_fixer.py   # rule-based baseline / no-API-key fallback
  patches.py       # patch validation (scope, sqlglot, no contract edits)
  sandbox.py       # test patch on sample data
  deploy.py        # approval policy, versioned deploy, recovery, validation, rollback
  llm.py           # the only file that calls the model (OpenAI-compatible API)
  api.py           # FastAPI: incidents, live agent trace, approvals, accepting real drift
  ui.html          # the incident page
  store.py         # SQLite schema + queries
pipelines/         # YAML definitions (generated by demo/generate.py)
demo/
  mock_sources.py  # fake orders/payments/customers/WMS APIs with "break" switches
  generate.py      # generates ~50 pipelines across 5 source systems
  nyc_taxi.py      # customer A: samples real NYC taxi months, writes its January 2009 pipelines
  jaffle_shop/     # customer B: dbt Labs' example dbt project on Postgres, with its datasentinel.yml contracts
eval/
  run_eval.py      # 12 + 6 held-out (or N generated) scenarios, scored against the original data; repeats, ablations
  generated.py     # 12 kinds of break applied to every API column they suit
  drift_recall.py  # breaks real taxi months on purpose: do the drift checks still notice?
  taxi_replay.py   # replays the real taxi months, scored against taxi_labels.py (written before any run)
  colab.ipynb      # runs the evaluation on a Colab GPU
  results/         # scores and agent traces per fixer
tests/
```

## 8. Evaluation

Each scenario breaks one thing in the mock sources and records the true cause:

| # | Scenario | Expected cause | Right outcome |
|---|---|---|---|
| 1 | `rename_field`: `amount` → `total_amount` | schema_change | fix |
| 2 | `nest_fields`: flat fields moved into a nested object | schema_change | fix |
| 3 | `type_change`: `created_at` ISO string → epoch int | schema_change | fix |
| 4 | `cents`: amounts ×100 | bad_values | fix |
| 5 | `drop_column`: no replacement | schema_change | escalate |
| 6 | `empty`: API returns 0 rows | source_outage | escalate |
| 7 | `duplicates`: repeated orders | bad_values | fix |
| 8 | `null_spike`: 20% of `customer_id` missing | bad_values | escalate |
| 9 | `volume_drop`: 80% of rows missing | volume_anomaly | escalate |
| 10 | `bad_transform`: a "developer" deploys a typo in `fct_orders` | transform_error | fix |
| 11 | `two_changes`: nested object + type change | schema_change | fix |
| 12 | `currency_case`: lower-case currency codes, only visible 2 pipelines downstream | schema_change or bad_values | fix |

In 5, 6, 8 and 9 the data is gone, so no SQL can bring it back. The right answer is to escalate, which tests that the agent doesn't fake a fix.

`eval/run_eval.py` runs the scenarios with one fixer (`--fixer agent`, `rules` or `hybrid`). It approves and deploys every submitted fix, then **compares the recovered tables with the ones from before the break**. Passing the platform's checks is not enough: a wrong conversion that gives plausible values can pass them all, and is still wrong. Each scenario ends as:

- **fixed:** the original data is back (ignoring letter case and rounding)
- **correctly escalated:** it could not be fixed, and the fixer said so
- **missed:** it could be fixed, but was escalated
- **false fix:** a fix was submitted, but the data is wrong or the incident should have been escalated (most important, should be 0)
- **error:** the fixer crashed, for example because the model was unreachable

**Held-out scenarios** (`--held-out`). The agent was improved by reading its traces on the 12 scenarios above, so its score on them is optimistic. Six more are kept for measuring only: `rename_two` (three fields renamed), `epoch_ms` (dates as milliseconds), `price_text` (prices as text with a unit), `fx_inverted` (exchange rates upside down), and two to escalate, `lost_links` (missing `payment_id`s) and `truncated` (70% of payments missing). Their agent traces are never used to change the agent. The tests prove that every fixable scenario has a solution the platform accepts.

It also reports whether the cause was right, sandbox runs, tool calls, tokens and time. Results and full agent traces are saved to `eval/results/`. `eval/colab.ipynb` runs it all on a Colab GPU.

**Generated scenarios** (`--generated N`, `eval/generated.py`). Twelve kinds of break (rename, number as text, epoch seconds, epoch milliseconds, ×100, wrapped in an object, upper-case categories, duplicates; and to escalate: column dropped, 20% nulls, 80% of rows missing, empty) applied to every demo API column each one suits: 194 combinations. A seed picks N of them evenly across kinds, so rare kinds count as much as common ones. None were used to build or tune a fixer. `--repeat K` runs everything K times and reports the range, because a sampled model doesn't answer the same way every time. `--ablate one-try` (one sandbox run, no learning from a failed test) and `--ablate no-profiles` (no data profiles, so no value comparison either) measure what each part of the agent adds. A break no check notices is reported as **undetected**.

**Real data** (`eval/taxi_replay.py`, `eval/taxi_labels.py`). A 0.1% sample of New York City's public yellow taxi files, January and July from 2009 to 2025 plus the first half of 2020, replayed month by month through the pipelines a customer would have written in January 2009 (`demo/nyc_taxi.py`). The files really changed: columns renamed, a new layout, types flipping, a capital letter added, a lockdown. What should happen each month, and what a competent engineer would do, was written from the data and committed before the first run. After each month the harness applies that response, so one mistake can't spoil the months after it. Each month is scored as quiet, false alarm, fixed, missed fix, correctly escalated or false fix; a fix must produce exactly what the correct fix produces from the same file.

The agent-vs-rules table is the headline result for the README and your resume.

## 9. Build plan

| Phase | Deliverable | Done when |
|---|---|---|
| 1 | Registry, connectors, Runner, SQLite store, demo mock sources + 50 generated pipelines | All pipelines run green on a schedule |
| 2 | Detector (schema drift + quality checks) + quarantine | Flipping the mock API's schema creates a failed run with a clear diff |
| 3 | Lineage + impact + circuit breaker | Downstream pipelines pause, and the impact report lists them |
| 4 | Incident state machine + tools + patch validation + sandbox + rules baseline | The rename scenario reaches `TESTED` in rules mode |
| 5 | Remediation agent loop + agent trace logging | Scenarios 1–3 reach `TESTED` in agent mode, including a retry after a failed sandbox run |
| 6 | Approval gate + UI (incident list, live agent trace, diff, approve/reject) + deploy, recovery, validation, rollback | The full API-change scenario reaches `RESOLVED` from the UI |
| 7 | Evaluation suite + scoreboard + README with results and a demo GIF | `run_eval.py` prints the agent-vs-rules table for all 12 scenarios |

## 10. Deliberately out of scope (for now)

Distributed execution, streaming sources, Airflow/dbt integration, multi-user auth, and multiple cooperating agents. One agent with good tools is easier to explain, debug and measure. Each can be added behind the same interfaces later if needed.
