# DataSentinel

An autonomous data engineering platform. It watches data pipelines, detects schema and data quality problems, and uses an LLM agent to diagnose them, write fixes, test them on sample data and recover the failed workflows, with human approval where it's required.

See [ARCHITECTURE.md](ARCHITECTURE.md) for the design and the build plan.

## Status

- **Phase 1 (done):** pipeline registry, connectors, runner, SQLite state, and a demo of 50 pipelines across 5 source systems.
- **Phase 2 (done):** data contracts, schema drift and quality checks, drift against history, and quarantine of bad output.
- **Phase 3 (done):** pipeline and column lineage, impact reports, and circuit breakers that pause everything downstream of a failure.
- **Phase 4 (done):** incidents, remediation tools, patch validation, a locked sandbox that tests a fix on the whole downstream chain, and a rule-based fixer as the baseline.
- **Phase 5 (almost done):** an LLM remediation agent (tool-use loop, budgets, full trace) on a free open model through Ollama. With `qwen3:8b` it has repaired renamed fields, restructured JSON, duplicates and a broken transform end to end. Dates that arrive as numbers are the open case. A human approves every fix it writes.
- **Phase 6 (done):** approval policy, incident UI, versioned deploys, recovery in one transaction, validation, and automatic rollback.
- **Phase 7 (in progress):** 12 scenarios, each scored by comparing the recovered tables with the original data, plus 6 held-out ones that are never used to tune the agent. Results so far are below.

![Approving a fix](docs/approval.png)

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

| 12 development scenarios | Rules fixer | Agent (`qwen3:8b`), first full run |
|---|---|---|
| Right outcome | 8/12 | 7/12 |
| Fixed, of 8 fixable | 4 | 4 |
| Correctly escalated, of 4 unfixable | 4 | 3 |
| False fixes | 0 | 1 |

They are good at different things: the agent fixed duplicates and a broken transform, which the rules can't, and missed the date conversions the rules handle. Its one false fix deleted 300 orders to pass a check, which the platform now refuses. Since that run the agent also gets better evidence; new results, including the held-out scenarios (rules: 2/6), are next.

```bash
.venv/bin/python -m eval.run_eval --fixer rules
.venv/bin/python -m eval.run_eval --fixer agent
.venv/bin/python -m eval.run_eval --fixer agent --held-out   # 6 scenarios never used to tune the agent
```

[Run it on a free open model in Colab](https://colab.research.google.com/github/dprincepiriyan/DataSentinel/blob/main/eval/colab.ipynb) (pick a GPU runtime).

The warehouse is `data/warehouse.duckdb` (schemas `raw`, `staging`, `marts`). Run history and pipeline versions are in `data/state.db`.
