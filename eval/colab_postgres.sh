#!/bin/bash
# Postgres and dbt on a Colab runtime, for eval/dbt_eval.py (Colab has no Docker). Run from the repo, after eval/colab_job.sh.
set -e
apt-get -qq install -y postgresql > /dev/null
service postgresql start
su postgres -c "psql -qc \"ALTER USER postgres PASSWORD 'datasentinel'\""
su postgres -c "psql -qtc \"SELECT 1 FROM pg_database WHERE datname = 'shop'\" | grep -q 1 || psql -qc 'CREATE DATABASE shop'"
[ -x .venv-dbt/bin/dbt ] || { python3 -m venv .venv-dbt && .venv-dbt/bin/pip install -q -r demo/jaffle_shop/requirements.txt; }
.venv-dbt/bin/dbt --version | head -2
