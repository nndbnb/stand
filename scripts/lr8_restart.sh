#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
# recovery-prepare already exported both checkpoints. Check files before stopping.
.venv/bin/python - <<'PY'
import sys
from pathlib import Path
sys.path.insert(0, 'jobs')
import lr8
for name in ('live', lr8.read('recovery_case')['name']):
    saved = lr8.read(name + '_checkpoint')
    relative = saved['path'].split('/opt/flink/state/', 1)[1]
    if not (Path('data/stream/flink') / relative / '_metadata').is_file():
        raise SystemExit('Checkpoint отсутствует: ' + name)
PY
docker compose --profile lab8 down
docker compose --profile lab8 up -d
docker compose up -d --wait --wait-timeout 300 stream broker registry warehouse
.venv/bin/python jobs/lr8.py recover
.venv/bin/python - <<'PY'
import sys
sys.path.insert(0, 'jobs')
import lr8
name = lr8.read('recovery_case')['name']
print(lr8.start(name, checkpoint=lr8.read(name + '_checkpoint')['path']))
PY
echo 'После RUNNING обоих заданий: .venv/bin/python jobs/lr8_experiment.py recovery-finish'
