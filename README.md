# DataSentinel

An autonomous data engineering platform. It watches data pipelines, detects schema and data quality problems, and uses an LLM agent to diagnose them, write fixes, test them on sample data and recover the failed workflows, with human approval where it's required.

![A payments API renames a field: DataSentinel quarantines the output, pauses 2 downstream pipelines, proposes and tests a fix, and recovers everything once a human approves](docs/demo.gif)

*A source renames `amount` to `total_amount`. DataSentinel quarantines the bad output and pauses everything downstream. The rule-based fixer writes a fix here (the LLM agent goes through the same steps) and tests it on the whole chain, and once someone approves it, it deploys the fix and recovers all 50 pipelines (20 s, real app, not sped up).*

See [ARCHITECTURE.md](ARCHITECTURE.md) for the design and the build plan.

## Status

- **Phase 1 (done):** pipeline registry, connectors, runner, SQLite state, and a demo of 50 pipelines across 5 source systems.
- **Phase 2 (done):** data contracts, schema drift and quality checks, drift against history, and quarantine of bad output.
- **Phase 3 (done):** pipeline and column lineage, impact reports, and circuit breakers that pause everything downstream of a failure.
- **Phase 4 (done):** incidents, remediation tools, patch validation, a locked sandbox that tests a fix on the whole downstream chain, and a rule-based fixer as the baseline.
- **Phase 5 (done):** an LLM remediation agent (tool-use loop, budgets, full trace) on a free open model through Ollama. It repairs renamed fields, restructured JSON, unit changes, duplicates, a broken transform and wrong currency codes end to end, and has never shipped a wrong fix in the evaluation. A human approves every fix it writes.
- **Phase 6 (done):** approval policy, incident UI, versioned deploys, recovery in one transaction, validation, and automatic rollback.
- **Phase 7 (done):** 12 scenarios, each scored by comparing the recovered tables with the original data, plus 6 held-out ones that were never used to tune the agent. Results are below.
- **Real data (in progress):** replaying 15 years of NYC taxi files, with expected outcomes written before the run. First results below.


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

| | Rules fixer | Agent, `qwen3:8b` | Agent, `qwen3:14b` |
|---|---|---|---|
| Right outcome, 12 development scenarios | 8/12 | 9/12 | **10/12** |
| Right outcome, 6 held-out scenarios | 2/6 | **5/6** | **5/6** |
| Fixed, of 12 fixable (both sets) | 4 | 8 | **9** |
| Correctly escalated, of 6 unfixable | 6/6 | 6/6 | 6/6 |
| False fixes (wrong data deployed) | 0 | **0** | **0** |

Each fix is deployed and the recovered tables are compared with the data from before the break; a fix that passes every check but changes the data counts as a false fix. The held-out row is the honest one: the rules fixer only knows the breaks it was written for, while the agent fixed 3 of the 4 fixable ones it had never seen. When the agent isn't sure it hands the incident to a human, so its misses cost time, not data.

Both models still miss dates that arrive as numbers (`type_change`, `two_changes`, `epoch_ms`); the rules fixer handles the first two. The traces show why: the agent found the right dates but as a timestamp *with* time zone, and didn't think of casting it. Sandbox failures now say so, and `query_sample` no longer trips on a trailing `;` (which cost `qwen3:8b` the `cents` scenario once). These two changes came after the run above, and the numbers don't include them yet. Raw results and traces are in [`eval/results/`](eval/results/).

```bash
.venv/bin/python -m eval.run_eval --fixer rules
.venv/bin/python -m eval.run_eval --fixer agent
.venv/bin/python -m eval.run_eval --fixer agent --held-out   # 6 scenarios never used to tune the agent
```

[Run it on a free open model in Colab](https://colab.research.google.com/github/dprincepiriyan/DataSentinel/blob/main/eval/colab.ipynb) (pick a GPU runtime).

### Real data: 15 years of NYC taxi trips

The scenarios above are synthetic. To test DataSentinel on changes nobody made up, it replays New York City's public yellow taxi files from 2009 to 2025 (January and July of each year, plus every month of early 2020) through the pipelines a customer's engineer would have written in January 2009: a raw table, a staging table, and two reports. The files really changed over those years. Expected outcomes for every month were written from the data and [committed before the first run](eval/taxi_labels.py).

| Month | What really changed | Expected | Rules fixer | Agent (`qwen3:8b`, `qwen3:14b`) |
|---|---|---|---|---|
| 2010-01 | Every column renamed; payment types cut to 3 letters (`CASH` → `CAS`) | fix | missed: names too different | missed: renames right, stuck on the payment codes |
| 2011-01 | New layout: coordinates replaced by zones, payment types now numbers | escalate | escalated | escalated |
| 2011-07 | Empty fee columns lose their type | fix | fixed | fixed |
| 2018-07 | Passenger count and rate code arrive as decimals | fix | fixed | fixed |
| 2020-03, 04 | Lockdown: trips fall by half, then by 92% | alert, then accept | alerted twice | alerted twice |
| 2023-07 | Zone IDs arrive as smaller integers; `airport_fee` gains a capital A | fix | fixed | fixed |

- **Real changes handled right: 6 of 7, for all three fixers. Wrong fixes: 0.**
- **2010 is where they differ.** The rules can't match `Start_Lon` to `pickup_longitude`. Both models mapped every renamed column, and `qwen3:14b` added the right casts on its second try. The sandbox then showed the payment report collapsing to one row, because of the truncated codes, and both models escalated with sandbox runs to spare, without looking at the payment values. The sandbox kept a half-right fix from shipping.
- **False alarms: 5 in 32 months where the labels say nothing changed**, the same for every fixer because they come from the checks. Two point at real fee changes the labels missed: New York's congestion surcharge in 2019, and the improvement surcharge rising from $0.30 to $1.00 in December 2022. Two are the recovery after the lockdown, when trips doubled. One comes from the small sample (375 trips in May 2020 make the average toll jumpy).

The replay found two things the synthetic tests never could. The date check compared with the median of past runs, which lags behind on pipelines that run rarely; it now compares with the last good run. And one real change, such as a lockdown, made every later run fail its drift checks forever; a person can now accept an escalated drift incident as the new normal, and the checks of that pipeline and everything downstream restart from it.

```bash
python -m demo.nyc_taxi prepare            # one-off: downloads about 6 GB, keeps a 0.1% sample (about 2 MB)
python -m eval.taxi_replay --fixer rules   # about a minute; --fixer agent takes 30 to 40 minutes on an L4
```

The warehouse is `data/warehouse.duckdb` (schemas `raw`, `staging`, `marts`). Run history and pipeline versions are in `data/state.db`.
