#!/bin/bash
# Postgres and dbt on a Colab runtime, for eval/dbt_eval.py (Colab has no Docker). Run from the repo, after eval/colab_job.sh.
set -eo pipefail  # any failure stops here, so the evaluation never runs half set up
apt-get -qq install -y postgresql > /dev/null
service postgresql start
su postgres -c "psql -qc \"ALTER USER postgres PASSWORD 'datasentinel'\""
su postgres -c "psql -qtc \"SELECT 1 FROM pg_database WHERE datname = 'shop'\" | grep -q 1 || psql -qc 'CREATE DATABASE shop'"
if [ ! -x .venv-dbt/bin/dbt ]; then
    rm -rf .venv-dbt
    pip install -q virtualenv  # Colab's Python has no ensurepip, so python -m venv can't install pip
    python3 -m virtualenv -q .venv-dbt
    .venv-dbt/bin/pip install -q -r demo/jaffle_shop/requirements.txt
fi
.venv-dbt/bin/dbt --version
