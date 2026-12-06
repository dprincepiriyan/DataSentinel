# DataSentinel

An autonomous data engineering platform. It watches data pipelines, detects schema and data quality problems, and uses an LLM agent to diagnose them, write fixes, test them on sample data and recover the failed workflows, with human approval where it's required.

See [ARCHITECTURE.md](ARCHITECTURE.md) for the design and the build plan.

## Status

Phase 1 is done: the pipeline registry, connectors, runner, SQLite state, and a demo of 50 pipelines across 5 source systems.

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

The warehouse is `data/warehouse.duckdb` (schemas `raw`, `staging`, `marts`). Run history and pipeline versions are in `data/state.db`.
