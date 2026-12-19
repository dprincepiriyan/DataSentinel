# Runbook

What to do when DataSentinel needs a person. Commands assume a checkout with `.venv`; under Docker, put
`docker compose exec worker` (or `ui`) in front, and read logs with `docker compose logs -f worker`.

## What runs

| Process | Command | Holds |
|---|---|---|
| Worker | `python -m datasentinel` | The only process that writes to the warehouse: runs pipelines every 60 s, opens incidents, runs the fixer, deploys approved fixes |
| UI | `uvicorn datasentinel.api:app --port 8000` | Read-only view plus approve, reject and accept; picked up by the worker within a second |
| State | `data/state.db` (SQLite) | Runs, checks, incidents, fixes, approvals, pipeline versions |
| Warehouse | `data/warehouse.duckdb`, or the customer's Postgres for dbt | The tables |
| Definitions | `pipelines/*.yaml`, or the dbt project's model files | What runs; deploys edit these |

Each worker cycle prints a line such as `cycle: 1 failed, 2 paused, 47 success`, then one line for each failure, open
breaker and incident.

## An incident opened

Open the UI and click the incident. Its state says what it is waiting for:

| State | Meaning | What to do |
|---|---|---|
| `REMEDIATING` | The fixer is working (the agent can take up to 15 minutes) | Wait |
| `AWAITING_APPROVAL` | A fix passed the sandbox on the whole downstream chain | Read the reasons and the diff, then approve or reject |
| `ESCALATED` | No safe fix: the fixer gave up, a fix was rejected or went stale, or a deploy rolled back | See below |
| `RESOLVED` | Fixed, or the source recovered by itself | Nothing |

**Approving.** A fix waits for a person when the agent wrote it, when it touches a high-criticality pipeline, when its
confidence is under 0.9, or when it does more than rename or cast columns. Check that the SQL keeps every row and does
not invent values: the sandbox refuses invented constants and lost rows, but you know the business. Approving deploys it,
recovers everything downstream and validates it. If any check fails, everything goes back as it was by itself, and the
incident is escalated as `ROLLED_BACK`.

**Stale fixes.** If a changed pipeline was edited between the test and your approval, the fix is not deployed (it was
tested on something else) and the incident is escalated. The next failing run opens a new incident with a fresh fix.

**Escalated.** The paused pipelines stay paused until the root pipeline succeeds again. Read the agent's trace in the
incident (every tool call and result), then do one of:

- **The data is right** (a holiday, a lockdown, a new market), and only drift checks failed: press *Accept as the new
  normal*. The batch is loaded, and drift checks for this pipeline and everything downstream compare only with runs from
  then on.
- **The source is broken and will be fixed upstream:** tell the owner (listed in the incident's impact report) and
  wait. The incident resolves on the first good run.
- **The pipeline needs a change:** edit its YAML (or dbt model) by hand. The worker reloads definitions every cycle,
  records the new version and resolves the incident when the pipeline succeeds. A YAML file that doesn't parse is
  skipped with a log line, and the last good definitions keep running.

## The worker stopped or was restarted

Start it again. At startup it cleans up anything a crash left half-done: a deploy caught in the middle is rolled back
(definitions, tables and drift history), and an incident caught during remediation is escalated with "the platform
stopped in the middle of this step". Nothing is deployed twice.

Under Docker, `restart: unless-stopped` restarts it by itself; the data and pipelines volumes keep every deployed fix.

## The model is not reachable

At startup the worker logs `model ... is not available ...; using the rules fixer` and carries on with the rules,
which fix schema changes on raw pipelines and escalate everything else. Start the model server (`ollama serve`, with
`OLLAMA_HOST=0.0.0.0` when the worker is in Docker) and restart the worker. If the model goes away while running,
that incident is escalated and the next one is tried again.

## A deploy needs undoing after it succeeded

Every definition version is kept in `pipeline_versions`. Write the old version back over the YAML file; the worker picks
it up on the next cycle like any edit:

```bash
sqlite3 data/state.db "SELECT version, created_at, created_by FROM pipeline_versions WHERE pipeline = 'stg_payments' ORDER BY version"
sqlite3 data/state.db "SELECT yaml FROM pipeline_versions WHERE pipeline = 'stg_payments' AND version = 3" > pipelines/stg_payments.yaml
```

## Reviewers

```bash
python -m datasentinel.api adduser NAME      # add someone, or set a new password for them
```

Users are in `data/users` (salted scrypt hashes, readable only by the owner). To remove someone, delete their line.
Every approval, rejection and acceptance is recorded under the signed-in name. Beyond localhost, put the UI behind HTTPS
(Basic sign-in sends the password with every request) and list its host names in `DATASENTINEL_HOSTS`.

## Sensitive data

Mark personal columns `sensitive: true` in the raw pipeline's contract. The agent then sees only their shape, never the
values. Check a new source for personal columns when you onboard it: unmarked columns are shown as they are, except email
addresses, which are always hidden.

## Backups

`data/state.db` is the record of what happened and what is deployed. Back it up while running with
`sqlite3 data/state.db ".backup state-backup.db"`. Copy `data/warehouse.duckdb` only while the worker is stopped.
Landed batches in `data/landing` are pruned to the newest good and newest failed batch per pipeline.

## Known limits

- One worker. Two workers on the same state would both run pipelines.
- Run history in `state.db` is never pruned. It grows by about one row per check per run; archive old runs if it gets
  large.
- Every pipeline runs every cycle; there are no per-pipeline schedules.
- No roles: anyone who can sign in can approve.
