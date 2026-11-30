#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
test -s .env && test -x .venv/bin/python
.venv/bin/python -m pip install -r jobs/requirements-lr8.txt
bash scripts/lr7_collector_ca.sh
.venv/bin/python jobs/lr8.py configure
docker compose --profile lab8 config --quiet
docker image inspect bigdata-stand/flink:1 >/dev/null 2>&1 || docker compose build stream
docker image inspect bigdata-stand/spark:2 >/dev/null 2>&1 || docker compose build spark
docker compose --profile lab7 stop
docker compose --profile lab8 up -d
docker compose up -d --wait --wait-timeout 300 broker registry warehouse stream
.venv/bin/python jobs/lr6.py registry
.venv/bin/python jobs/lr8.py status
echo 'Далее измерь задержки за сутки: .venv/bin/python jobs/lr8.py latency YYYY-MM-DD'
