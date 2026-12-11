#!/bin/bash
# One evaluation job on a Colab GPU runtime, driven from a laptop with the Colab CLI (github.com/googlecolab/google-colab-cli):
#
#   colab new -s job1 --gpu L4
#   colab upload -s job1 eval/colab_job.sh /content/job.sh
#   echo '!LLM_MODEL=qwen3:14b nohup bash /content/job.sh python -m eval.run_eval --fixer agent --generated 48 > /dev/null 2>&1 &' | colab exec -s job1
#   echo '!cat /content/results/progress.log' | colab exec -s job1        # START / OK / FAILED lines
#   colab download -s job1 /content/results/out.json eval/results/...     # the command's --out file
#   colab stop -s job1
#
# Sets up the project and Ollama with $LLM_MODEL (default qwen3:14b), then runs the command given, logging to /content/results.
R=/content/results
mkdir -p $R
export LLM_MODEL=${LLM_MODEL:-qwen3:14b} PYTHONWARNINGS=ignore
log() { echo "$(date -u +%H:%M) $*" >> $R/progress.log; }
log START setup
cd /content
[ -d DataSentinel ] || git clone -q https://github.com/dprincepiriyan/DataSentinel.git
cd DataSentinel && git pull -q && pip install -q -r requirements.txt > $R/setup.log 2>&1 || { log FAILED setup; exit 1; }
if ! command -v ollama > /dev/null; then
    (apt-get -qq update && apt-get -qq install -y zstd pciutils && curl -fsSL https://ollama.com/install.sh | sh) >> $R/setup.log 2>&1
fi
OLLAMA_CONTEXT_LENGTH=16384 nohup ollama serve >> $R/ollama.log 2>&1 &
for _ in $(seq 60); do curl -sf localhost:11434/api/version > /dev/null && break; sleep 1; done
ollama pull "$LLM_MODEL" >> $R/setup.log 2>&1 || { log FAILED setup: could not pull "$LLM_MODEL"; exit 1; }
log OK setup "$(git log --oneline -1)"
log START "$*"
if "$@" > $R/job.log 2>&1; then log OK job; else log FAILED job: "$(tail -c 300 $R/job.log | tr '\n' ' ')"; fi
log ALL DONE
