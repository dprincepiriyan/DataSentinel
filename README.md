# DataSentinel

[![tests](https://github.com/dprincepiriyan/DataSentinel/actions/workflows/tests.yml/badge.svg)](https://github.com/dprincepiriyan/DataSentinel/actions/workflows/tests.yml)

An autonomous data engineering platform. It watches data pipelines, detects schema and data quality problems, and uses an LLM agent to diagnose them, write fixes, test them on sample data and recover the failed workflows, with human approval where it's required.

![Payment amounts suddenly arrive in cents: DataSentinel quarantines them and pauses 2 downstream pipelines, the agent works out the unit change, writes amount / 100, tests it on the whole chain, and everything recovers once a person approves](docs/demo.gif)

*Payment amounts suddenly arrive 100× too large (cents instead of dollars). DataSentinel quarantines them and pauses everything downstream. The rules can't fix this, so the LLM agent (`qwen3:14b`) takes over: it works out the unit change, writes `amount / 100`, and tests it on all 3 affected pipelines. Once a person approves, it deploys and all 50 pipelines recover. The real app, recorded on a Colab GPU; the agent's 3 minutes of thinking are shown sped up, as labelled.*

See [ARCHITECTURE.md](ARCHITECTURE.md) for the design and the build plan.

## Status

- **Phase 1 (done):** pipeline registry, connectors, runner, SQLite state, and a demo of 50 pipelines across 5 source systems.
- **Phase 2 (done):** data contracts, schema drift and quality checks, drift against history, and quarantine of bad output.
- **Phase 3 (done):** pipeline and column lineage, impact reports, and circuit breakers that pause everything downstream of a failure.
- **Phase 4 (done):** incidents, remediation tools, patch validation, a locked sandbox that tests a fix on the whole downstream chain, and a rule-based fixer as the baseline.
- **Phase 5 (done):** an LLM remediation agent (tool-use loop, budgets, full trace) on a free open model through Ollama. It repairs renamed fields, restructured JSON, unit changes, duplicates, a broken transform and wrong currency codes end to end, with one wrong fix in all its evaluation runs since the safety checks were added (an invented date, week 5), whose cause is now blocked. A human approves every fix it writes.
- **Phase 6 (done):** approval policy, incident UI, versioned deploys, recovery in one transaction, validation, and automatic rollback.
- **Phase 7 (done):** 12 development and 6 held-out scenarios, 48 generated ones never seen by the agent, repeated runs and ablations, each scored by comparing the recovered tables with the original data. Results are below.
- **Real data (done for review):** 15 years of NYC taxi files replayed month by month, with expected outcomes written before the run. Results below.
- **dbt on Postgres (done):** DataSentinel plugs into a real dbt project, detects, fixes the staging model the dbt way, and deploys with rollback. On 12 loader-style breaks dbt alone noticed 10, DataSentinel 12, and handled 10 right with no wrong fix ([case study](docs/case-study-dbt.md)).
- **dbt on BigQuery (rules done):** the same connector on a second warehouse and SQL dialect, on BigQuery's free sandbox. On 13 breaks dbt alone noticed 10, DataSentinel 13, and the rules handled 8 right with no wrong fix; the agent run is next ([case study](docs/case-study-bigquery.md)).
- **Operations (week 7, done):** Docker, tests on every push, sign-in for reviewers, sensitive columns shown to the model only as their shape, and a [runbook](docs/runbook.md).


## Quickstart

```bash
python -m venv .venv && .venv/bin/pip install -r requirements.txt

# terminal 1: fake source APIs (e-commerce, payments, external FX, WMS)
.venv/bin/uvicorn demo.mock_sources:app --port 9000

# terminal 2
.venv/bin/python -m demo.generate          # writes pipelines/*.yaml and the CRM database
.venv/bin/python -m datasentinel --once    # one cycle: "50 success"
.venv/bin/python -m datasentinel           # keep running every 60s

.venv/bin/pytest                           # tests
```

Or everything in Docker (fake sources, worker and UI; your data stays in Docker volumes):

```bash
docker compose up --build -d
docker compose run --rm ui python -m datasentinel.api adduser yourname   # once
docker compose logs -f worker              # UI on http://localhost:8000
```

The agent uses Ollama on the host if it is reachable (`OLLAMA_HOST=0.0.0.0 ollama serve`), otherwise the rules fixer. What to do when something goes wrong in operation is in the [runbook](docs/runbook.md).

### Break a source

```bash
curl -X POST localhost:9000/admin/break/rename_field   # payments API renames amount -> total_amount
.venv/bin/python -m datasentinel --once
#   failed: raw_payments: quarantined: schema: removed amount; added total_amount DOUBLE
#   breaker open on raw_payments: 2 pipelines paused (2 high criticality: stg_payments, payment_reconciliation); 3 columns at risk; owners: finance-team
#   incident #1 raw_payments: TESTED (schema_change, confidence 0.67): Map the new source schema back to the contract: amount <- source."total_amount"
curl -X POST localhost:9000/admin/reset
```

Other breaks: `nest_fields`, `type_change`, `drop_column`, `cents`, `empty`, `duplicates`, `null_spike`, `volume_drop`, `currency_case` (only visible downstream, in `fct_orders`). Quarantined output is in the `quarantine` schema.

### Approve and deploy a fix

```bash
# terminal 3: incident UI on http://localhost:8000
.venv/bin/python -m datasentinel.api adduser yourname   # once: who may sign in and approve
.venv/bin/uvicorn datasentinel.api:app --port 8000
```

Keep the worker running (`python -m datasentinel`), break a source, and open the page. Once the fix has passed the sandbox, approve it there. The worker deploys it, recovers everything downstream and resolves the incident, or rolls back if a check fails.

Deploying edits the YAML in `pipelines/`. Run `python -m demo.generate` to get the original demo pipelines back.

### The agent (free, local model)

```bash
sudo pacman -S ollama            # or see ollama.com for other systems
OLLAMA_CONTEXT_LENGTH=16384 ollama serve &
ollama pull qwen3:8b
.venv/bin/python -m datasentinel --once                 # agent is the default fixer
.venv/bin/python -m datasentinel --once --fixer rules   # rule-based baseline
```

Any OpenAI-compatible endpoint works: set `LLM_BASE_URL`, `LLM_MODEL` and `LLM_API_KEY`. If the model is not available, the rules fixer is used.

### Evaluation

Every fix is approved, deployed, and the recovered tables are compared with the data from before the break. A fix that passes every check but changes the data counts as a **false fix**. Unfixable breaks (data really gone) should be escalated, not "fixed".

| | Rules | Agent, `qwen3:8b` | Agent, `qwen3:14b` | **Rules first, then the agent** |
|---|---|---|---|---|
| 12 development scenarios | 8/12 | 9/12 | 10/12 | 11/12 (8b), **12/12** (14b) |
| 6 held-out scenarios, never used for tuning | 2/6 | 6/6 | 6/6 | 6/6 |
| **48 generated scenarios, never seen** | 32/48 | 45/48 | 42, 43, 40 (3 runs) | **44, 45, 43** (14b), **47** (8b) |
| False fixes in these runs | 0 | 0 | 0 | 0 |

The generated scenarios apply 12 kinds of break to columns across 8 sources (`eval/generated.py`), evenly across kinds with a fixed seed; nothing was tuned on them. `qwen3:14b` ran 3 times with different seeds to show the spread; `qwen3:8b` ran once.

| Kind of break (generated) | Rules | `qwen3:14b`, 3 runs |
|---|---|---|
| Amounts ×100 | 0/4 | 4, 4, 4 |
| Category values in capitals | 0/3 | 3, 3, 3 |
| Duplicate rows | 0/4 | 3, 4, 2 |
| Renames (one only in letter case) | 4/5 | 5, 5, 5 |
| Dates as epoch seconds | **4/4** | 2, 2, 1 |
| Dates as epoch milliseconds | 0/4 | 1, 1, 1 |
| Number as text, nested object, dropped column, nulls, empty feed, missing rows | all right | all right |

The agent wins wherever judgment is needed (units, value formats, duplicates, odd renames); the rules win on the mechanical date conversion. So the worker now runs **the rules first and hands the agent whatever they can't fix** (`--fixer hybrid`, the default). The hybrid numbers above are worked out from the same runs, since the rules are deterministic.

**Since then (week 5).** These scenarios were studied to make the changes below, so the new numbers are not a blind test.

- **Dates.** In 8 runs, all 37 missed date breaks had one cause: the models saw that the number was a date, then said DuckDB can't convert it. The schema diff now carries the exact SQL, with the unit read from the data. The rules go from 32 to 36 of 48; `qwen3:14b` fixes all 8 date breaks instead of 2 or 3, and gets 45/48, 12/12 and 6/6 on its own.
- **The first false fix, and the hole behind it.** In that same run `qwen3:14b` filled 300 missing order dates with a plausible invented one, `COALESCE(created_at, '2026-11-01'::TIMESTAMP)`. The rule against made-up values only knew bare constants. Now any fallback that reads no column is refused, and whatever the SQL says, the sandbox refuses a raw table with fewer gaps than its source. Rerun 3 times on the nulls and duplicates breaks: 24/24 right, with the guards refusing invented values or deleted records in 10 of the 12 nulls runs. The model can't be trusted to follow "never invent data", so the platform enforces it.
- **One option made the small model worse.** Letting the agent change several pipelines at once, `qwen3:8b` filled the option with junk and dropped from 45 to 42. It is now offered only when a broken table has several readers, and with that and the date fix `qwen3:8b`, a 5 GB model, gets **48/48, 12/12 and 6/6** on its own with no false fix (one run each, the 48 in two sittings).

**What each part of the agent adds** (`qwen3:14b`, 48 generated scenarios):

| | Correct |
|---|---|
| Full agent (3 runs) | 42, 43, 40 |
| One sandbox run only, no learning from a failed test | 38 |
| No data profiles, so no comparison with the last good data | 38 |

Both ablations hit the hardest breaks: without retries or without profiles the date fixes drop to 0. Raw results and every agent trace are in [`eval/results/`](eval/results/).

```bash
.venv/bin/python -m eval.run_eval --fixer rules
.venv/bin/python -m eval.run_eval --fixer hybrid --held-out            # 6 scenarios never used to tune the agent
.venv/bin/python -m eval.run_eval --fixer agent --generated 48 --repeat 3
.venv/bin/python -m eval.run_eval --fixer agent --generated 48 --ablate one-try
```

The evaluation runs on Colab GPUs: [the notebook](https://colab.research.google.com/github/dprincepiriyan/DataSentinel/blob/main/eval/colab.ipynb), or `eval/colab_job.sh` with the [Colab CLI](https://github.com/googlecolab/google-colab-cli), which ran this whole table on three GPUs at once for about 32 compute units.

### Real data: 15 years of NYC taxi trips

The scenarios above are synthetic. To test DataSentinel on changes nobody made up, it replays New York City's public yellow taxi files from 2009 to 2025 (January and July of each year, plus every month of early 2020) through the pipelines a customer's engineer would have written in January 2009: a raw table, a staging table, and two reports. The files really changed over those years. Expected outcomes for every month were written from the data and [committed before the first run](eval/taxi_labels.py).

| Month | What really changed | Expected | Rules fixer | Agent (`qwen3:8b`, `qwen3:14b`) | Rules, then agent (`qwen3:14b`) |
|---|---|---|---|---|---|
| 2010-01 | Every column renamed; payment types cut to 3 letters (`CASH` → `CAS`) | fix | missed: names too different | missed: renames right, stuck on the payment codes | **fixed*** |
| 2011-01 | New layout: coordinates replaced by zones, payment types now numbers | escalate | escalated | escalated | escalated |
| 2011-07 | Empty fee columns lose their type | fix | fixed | fixed | fixed (by the rules) |
| 2018-07 | Passenger count and rate code arrive as decimals | fix | fixed | fixed | fixed (by the rules) |
| 2020-03, 04 | Lockdown: trips fall by half, then by 92% | alert, then accept | alerted twice | alerted twice | alerted twice |
| 2023-07 | Zone IDs arrive as smaller integers; `airport_fee` gains a capital A | fix | fixed | fixed | fixed |

- **Real changes handled right: 6 of 7 for the rules and each agent alone, 7 of 7 for rules-then-agent. Wrong fixes: 0.**
- **2010 is where they differ.** The rules can't match `Start_Lon` to `pickup_longitude`. Both models mapped every renamed column, and `qwen3:14b` added the right casts on its second try. The sandbox then showed the payment report collapsing to one row, because of the truncated codes, and both models escalated with sandbox runs to spare, without looking at the payment values. The sandbox kept a half-right fix from shipping. After that run, a failed attempt started to list the values that differ from the last good data (`Payment_Type` was `CASH`, now `CAS`); with it, the agent fixed 2010 too. \*So 2010 is not a blind test of that change; the held-out and generated scenarios above are.
- **False alarms: 5 in 32 months where the labels say nothing changed**, the same for every fixer because they come from the checks. Two point at real fee changes the labels missed: New York's congestion surcharge in 2019, and the improvement surcharge rising from $0.30 to $1.00 in December 2022. Two are the recovery after the lockdown, when trips doubled. One comes from the small sample (375 trips in May 2020 make the average toll jumpy). Week 5 brings it down to 3, below.

**Fewer false alarms without looking away (week 5).** The row count may now also be near the last good run, because after a collapse the median lags behind a steady recovery. An average that is out of its range by less than two standard errors counts as chance. Those rules were written with the months above in view, so they were tested on 25 more: every other month of the recovery, mid-2020 to 2022, labelled and committed before the first run.

| Rules fixer | Before | First version | Now |
|---|---|---|---|
| False alarms, original 39 months | 5 | 3 | **3** |
| False alarms, 64 months with the new ones | 5 | 4 | **3** |
| Real problems handled right, 64 months | 8/9 | **6/9** | **8/9** |

The blind test caught a mistake in the first version. The city's files hold single corrupt trips: one of 53,902 miles in May 2021, and one in December 2022 with a fare of -$44 million and a tip of +$44 million. One absurd value makes an average look uncertain, so the new rule excused it. Now an average that rests on a few rows gets no benefit of the doubt, and both are caught; the last column is therefore no longer a blind result. Of the 3 alarms left in the 64 months, one is the 2019 fee change, one is three trips dated 2002 that the labels missed, and one follows from accepting those. `eval/drift_recall.py` breaks the real months on purpose to check the other side: every amount ×100 or ÷100 is still caught (462 of 462). For row counts the price is small: 80% of rows missing is caught in 31 of 33 months (32 before).

The replay found two things the synthetic tests never could. The date check compared with the median of past runs, which lags behind on pipelines that run rarely; it now compares with the last good run. And one real change, such as a lockdown, made every later run fail its drift checks forever; a person can now accept an escalated drift incident as the new normal, and the checks of that pipeline and everything downstream restart from it.

```bash
python -m demo.nyc_taxi prepare            # one-off: downloads about 6 GB, keeps a 0.1% sample (about 2 MB)
python -m eval.taxi_replay --fixer rules   # about a minute; --fixer agent takes 30 to 40 minutes on an L4
python -m demo.nyc_taxi prepare --recovery # the 25 recovery months, about 1 GB more; then --recovery in the replay too
python -m eval.drift_recall                # are real breaks still caught?
```

The warehouse is `data/warehouse.duckdb` (schemas `raw`, `staging`, `marts`). Run history and pipeline versions are in `data/state.db`.
