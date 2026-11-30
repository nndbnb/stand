"""ЛР8. Запуск из WSL: .venv/bin/python jobs/lr8.py --help."""
from __future__ import annotations

import argparse
import csv
import fcntl
import gzip
import hashlib
import json
import math
import os
import re
import subprocess
import sys
import tempfile
import time
from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from dotenv import dotenv_values, set_key
import lr5

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "data/lr8"
UTC = timezone.utc


def environment():
    return {**dotenv_values(ROOT / ".env"), **{k: v for k, v in os.environ.items()
            if k.startswith(("S3_", "CATALOG_", "WAREHOUSE_", "LR8_"))}}


def save(name, value):
    OUT.mkdir(parents=True, exist_ok=True)
    path = OUT / (name + ".json")
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(value, ensure_ascii=False, indent=2, default=str) + "\n")
    tmp.replace(path)
    return value


def read(name):
    return json.loads((OUT / (name + ".json")).read_text())


def stamp(value):
    result = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if result.tzinfo is None:
        raise ValueError("Время должно содержать часовой пояс")
    return result.astimezone(UTC)


def redact(text):
    for k, v in environment().items():
        if v and any(s in k for s in ("PASSWORD", "SECRET", "ACCESS_KEY", "TOKEN")):
            text = text.replace(v, "<hidden>")
    return text


def compose(*args, input=None):
    proc = subprocess.run(["docker", "compose", *args], cwd=ROOT, input=input,
                          text=True, capture_output=True)
    if proc.returncode:
        raise RuntimeError(redact((proc.stderr + proc.stdout)[-3500:]))
    return proc.stdout


def api(path, method="GET"):
    import requests
    env = environment()
    response = requests.request(method, "http://localhost:" + env.get("PORT_STREAM", "8083") + path, timeout=20)
    response.raise_for_status()
    return response.json() if response.content else {}


def cancel(name):
    state = read(name)
    api("/jobs/" + state["job_id"] + "?mode=cancel", method="PATCH")
    return {"job_id": state["job_id"], "cancel_requested": True}


def configure():
    env = environment()
    files = env["COMPOSE_FILE"].split(":")
    if "compose.broker-kafka.yaml" not in files or "compose.bi-datalens.yaml" not in files:
        raise ValueError("Ожидались Kafka и DataLens варианта 12")
    for name in ("compose.stream-flink.yaml", "compose.lr8.yaml"):
        if name not in files:
            files.append(name)
    OUT.mkdir(parents=True, exist_ok=True)
    if not (OUT / "env.before-lr8").exists():
        path = OUT / "env.before-lr8"
        path.write_text((ROOT / ".env").read_text())
        path.chmod(0o600)
    for k, v in {"STREAM": "flink", "COLLECTOR_MODE": "produce", "COMPOSE_FILE": ":".join(files)}.items():
        set_key(ROOT / ".env", k, v, quote_mode="never")
    # These bind mounts may already belong to container UIDs. Prepare their
    # permissions through the root stand-init service, as for the base stand.
    compose("run", "--rm", "--no-deps", "--entrypoint", "/bin/sh", "stand-init", "-c",
            "mkdir -p /stand/stream/flink /stand/lr8/maintenance && "
            "chmod 0777 /stand/stream/flink /stand/lr8/maintenance")
    for name in ("NOTES.md", "CATALOG.md"):
        section = (ROOT / "docs/lr8" / name).read_text()
        target = ROOT / name
        if section.splitlines()[0] not in target.read_text().splitlines():
            with target.open("a") as f:
                f.write("\n" + section)
    return {"profile": "lab8", "collector_mode": "produce"}


def raw_events(day):
    """Closed S3 files, streamed one line at a time. No synthetic observations."""
    env = environment()
    s3 = lr5.s3_client(env)
    prefix = env.get("COLLECTOR_LAKE_PREFIX", "raw").strip("/") + f"/stream/dt={day}/"
    reported = None
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=env["S3_BUCKET"], Prefix=prefix):
        for obj in sorted(page.get("Contents", []), key=lambda item: item["Key"]):
            if obj["Key"].endswith(".jsonl.gz"):
                if reported is None or time.monotonic() - reported >= 5:
                    print("S3: " + obj["Key"], file=sys.stderr, flush=True)
                    reported = time.monotonic()
                body = s3.get_object(Bucket=env["S3_BUCKET"], Key=obj["Key"])["Body"]
                try:
                    with gzip.GzipFile(fileobj=body) as source:
                        for line in source:
                            yield json.loads(line)
                finally:
                    body.close()


def choose_policy(p99, poll_seconds):
    watermark = max(1, math.ceil(p99 + poll_seconds))
    # Non-overlapping windows tile one hour exactly. The wait also includes
    # one checkpoint interval, so window size alone is not the panel freshness.
    candidates = (60, 120, 180, 300, 600, 900, 1800, 3600)
    window = next((n for n in candidates if n >= max(60, 2 * poll_seconds)), 3600)
    return {"watermark_seconds": watermark, "window_seconds": window,
            "reason": "watermark = ceil(p99 + poll interval); window >= 2 polls and divides 3600"}


def latency(day):
    if day >= datetime.now(UTC).date():
        raise ValueError("Для замера нужны прошедшие UTC-сутки")
    import duckdb
    print(f"LATENCY {day}: читаю закрытые файлы S3", file=sys.stderr, flush=True)
    with tempfile.TemporaryDirectory() as folder:
        path = Path(folder) / "lag.csv"
        invalid = negative = total = 0
        reported = time.monotonic()
        with path.open("w", newline="") as output:
            writer = csv.writer(output)
            writer.writerow(("seconds", "received"))
            for row in raw_events(day):
                total += 1
                try:
                    received = stamp(row["received_at"])
                    delay = (received - stamp(row["event_time"])).total_seconds()
                    if received.date() != day:
                        raise ValueError("wrong receive partition")
                    if delay < 0:
                        negative += 1
                    writer.writerow((delay, received.replace(tzinfo=None).isoformat()))
                except (ValueError, TypeError, KeyError):
                    invalid += 1
                if total % 10000 == 0 and time.monotonic() - reported >= 5:
                    print(f"LATENCY: прочитано {total:,}, некорректных {invalid}, "
                          f"отрицательных {negative}", file=sys.stderr, flush=True)
                    reported = time.monotonic()
        print(f"LATENCY: прочитано {total:,}; считаю процентили", file=sys.stderr, flush=True)
        with duckdb.connect() as db:
            count, quantiles, first, last, polls, minimum, maximum = db.execute("""SELECT count(*),
                quantile_cont(seconds, [0.5,0.95,0.99]), min(received), max(received),
                count(DISTINCT received), min(seconds), max(seconds)
                FROM read_csv(?, header=true, columns={'seconds':'DOUBLE','received':'TIMESTAMP'})""",
                [str(path)]).fetchone()
    if count < 2:
        raise ValueError("Недостаточно реальных событий за выбранные сутки")
    duration = max(1, (last - first).total_seconds())
    policy = choose_policy(max(0, quantiles[2]), float(environment().get("COLLECTOR_POLL_SECONDS", "10")))
    result = save("latency", {"day": str(day), "total": total, "valid": count,
        "invalid": invalid, "negative": negative, "p50_seconds": quantiles[0],
        "p95_seconds": quantiles[1], "p99_seconds": quantiles[2],
        "min_seconds": minimum, "max_seconds": maximum,
        "quantile_population": "Все корректные разности received_at - event_time, включая отрицательные",
        "first_received_utc": str(first), "last_received_utc": str(last),
        "events_per_second_observed": count / duration, "distinct_receive_times": polls,
        "receive_times_per_second": polls / duration, **policy})
    update_notes("latency", json.dumps(result, ensure_ascii=False, indent=2))
    return result


def update_notes(kind, value):
    path = ROOT / "NOTES.md"
    begin, end = f"<!-- lr8-{kind} -->", f"<!-- /lr8-{kind} -->"
    text = path.read_text()
    before, body = text.split(begin, 1)
    _, after = body.split(end, 1)
    path.write_text(before + begin + "\n```json\n" + value + "\n```\n" + end + after)


def render(config, checkpoint=None):
    if not re.fullmatch(r"events_rt(?:_[a-z0-9_]+)?", config["table"]):
        raise ValueError("Неверное имя таблицы опыта")
    env = environment()
    values = {k: str(env[k]) for k in ("CATALOG_URI", "CATALOG_WAREHOUSE", "S3_ENDPOINT",
              "S3_ACCESS_KEY", "S3_SECRET_KEY", "S3_REGION", "BROKER_BOOTSTRAP", "REGISTRY_URL")}
    values.update({"JOB_NAME": config["name"], "TABLE": config["table"], "TOPIC": config["topic"],
                   "GROUP": "lr8-" + config["name"],
                   "WINDOW_SECONDS": str(config["window_seconds"]),
                   "WATERMARK_SECONDS": str(config["watermark_seconds"])})
    template = (ROOT / "jobs/stream.sql").read_text()
    recovery = ""
    if checkpoint:
        if not re.fullmatch(r"file:/+opt/flink/state/checkpoints/[a-f0-9]+/chk-[0-9]+", checkpoint):
            raise ValueError("Неожиданный путь checkpoint")
        recovery = "SET 'execution.state-recovery.path' = '" + checkpoint + "';"
    values["RECOVERY"] = recovery
    for key, value in values.items():
        if key != "RECOVERY":
            value = value.replace("'", "''")
        template = template.replace("{{" + key + "}}", value)
    if re.search(r"\{\{[A-Z_]+\}\}", template):
        raise ValueError("Не все параметры SQL заполнены")
    return template


@contextmanager
def lock():
    OUT.mkdir(parents=True, exist_ok=True)
    with (OUT / "command.lock").open("a") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX)
        yield


def start(name="live", config=None, checkpoint=None):
    if not re.fullmatch(r"[a-z0-9_]+", name):
        raise ValueError("Недопустимое имя опыта")
    with lock():
        state_path = OUT / (name + ".json")
        state = read(name) if state_path.exists() else None
        jobs = api("/jobs/overview")["jobs"]
        matching = [j for j in jobs if j["name"] == "lr8_" + name]
        active = [j for j in jobs
                  if j["state"] not in ("FINISHED", "FAILED", "CANCELED")]
        if state and state.get("phase") == "submitting":
            submitted_ms = stamp(state["submitted_utc"]).timestamp() * 1000
            recent = [j for j in active if j["name"] == "lr8_" + name
                      and j["start-time"] >= submitted_ms - 2000]
            if recent:
                if checkpoint and checkpoint != state.get("checkpoint"):
                    raise ValueError("Предыдущая попытка ещё активна с другим checkpoint. "
                                     "Проверь status и Exceptions во Flink; дождись FAILED "
                                     "или отмени только это задание перед recover")
                recovered = max(recent, key=lambda j: j["start-time"])
                state.update({"job_id": recovered["jid"], "phase": "submitted"})
                save(name, state)
                return {**state, "attached_to_existing_submission": True}
            # SQL validation can fail before submission. Retry the same plan safely.
            config = state["config"]
            if not checkpoint:
                state_path.unlink()
                state = None
        if any(j["name"] == "lr8_" + name for j in active):
            raise ValueError("Это задание уже запущено. Используй status")
        if checkpoint:
            if not state:
                raise ValueError("Не найден сохранённый план задания")
            config = state["config"]
            digest = hashlib.sha256((ROOT / "jobs/stream.sql").read_bytes()).hexdigest()
            if state.get("template_sha256") != digest:
                raise ValueError("SQL изменился после checkpoint; восстанови исходный jobs/stream.sql")
        elif state:
            raise ValueError("Есть предыдущий запуск. Используй recover с checkpoint, чтобы избежать дублей")
        if config is None:
            policy = read("latency")
            config = {"name": "lr8_live", "table": "events_rt",
                      "topic": environment().get("COLLECTOR_TOPIC", "moex.tqbr.events"),
                      "window_seconds": policy["window_seconds"],
                      "watermark_seconds": policy["watermark_seconds"]}
        sql = render(config, checkpoint)
        if checkpoint:
            relative = checkpoint.split("/opt/flink/state/", 1)[1]
            metadata = ROOT / "data/stream/flink" / relative / "_metadata"
            if not metadata.is_file():
                raise ValueError("Checkpoint отсутствует на диске WSL: " + checkpoint
                                 + ". План запуска не изменён")
        path = OUT / (name + ".sql")
        path.write_text(sql)
        # A readable SQL file is required by Flink's container user.
        path.chmod(0o644)
        digest = hashlib.sha256((ROOT / "jobs/stream.sql").read_bytes()).hexdigest()
        save(name, {"config": config, "submitted_utc": datetime.now(UTC).isoformat(),
                    "checkpoint": checkpoint, "phase": "submitting", "template_sha256": digest})
        output = compose("exec", "-T", "stream", "./bin/sql-client.sh", "-f", "/opt/lr8/" + path.name)
        matches = re.findall(r"Job ID:\s*([a-f0-9]{32})", output)
        if not matches or "[ERROR]" in output:
            raise RuntimeError("Flink SQL не подтвердил запуск. " + redact(output[-2500:]))
        job = api("/jobs/" + matches[-1])
        result = save(name, {"config": config, "job_id": matches[-1],
                            "phase": "failed" if job["state"] in ("FAILED", "CANCELED", "FINISHED") else "submitted",
                            "template_sha256": digest, "checkpoint": checkpoint,
                            "submitted_utc": datetime.now(UTC).isoformat()})
        if result["phase"] == "failed":
            details = api("/jobs/" + matches[-1] + "/exceptions").get("root-exception", "")
            raise RuntimeError(f"Flink: {job['state']}. " + redact(details[:2000]))
        return result


def checkpoint(name):
    state = read(name)
    result = api("/jobs/" + state["job_id"] + "/checkpoints")
    completed = result.get("latest", {}).get("completed")
    if not completed or not completed.get("external_path"):
        raise ValueError("У задания ещё нет завершённого checkpoint")
    path = completed["external_path"]
    local = ROOT / "data/stream/flink" / path.split("/opt/flink/state/", 1)[1] / "_metadata"
    if not local.is_file():
        raise ValueError("Checkpoint отсутствует на диске WSL")
    return save(name + "_checkpoint", {"job_id": state["job_id"], "path": path,
        "id": completed["id"], "saved_utc": datetime.now(UTC).isoformat()})


def warehouse():
    env = environment()
    ch = lr5.Warehouse(env)
    quote = lr5.quote
    uri = quote(env["CATALOG_URI"])
    key = quote(env["S3_ACCESS_KEY"])
    secret = quote(env["S3_SECRET_KEY"])
    endpoint = quote(env["S3_ENDPOINT"].rstrip("/") + "/" + env["S3_BUCKET"])
    catalog_warehouse = quote(env["CATALOG_WAREHOUSE"])
    # CREATE DATABASE SETTINGS requires SQL literals in ClickHouse 26.3.
    ch.query(f"""CREATE DATABASE IF NOT EXISTS lake_ice
        ENGINE=DataLakeCatalog({uri}, {key}, {secret})
        SETTINGS catalog_type='rest', storage_endpoint={endpoint}, warehouse={catalog_warehouse}""")
    return ch


def view():
    ch = warehouse()
    ch.query("CREATE OR REPLACE VIEW mart.events_rt AS SELECT * FROM lake_ice.`clean.events_rt`")
    return {"rows": ch.rows("SELECT count() AS n FROM mart.events_rt")[0]["n"]}


def table_rows(table):
    if not re.fullmatch(r"events_rt(?:_[a-z0-9_]+)?", table):
        raise ValueError("Неверная таблица")
    return warehouse().rows(f"""SELECT formatDateTime(window_start, '%Y-%m-%d %H:%i:%S', 'UTC') AS start,
        formatDateTime(window_end, '%Y-%m-%d %H:%i:%S', 'UTC') AS end,
        SECID, events, entities, qty_sum FROM lake_ice.`clean.{table}` ORDER BY start, end, SECID""")


def assert_unique(rows):
    keys = [(r["start"], r["end"], r["SECID"]) for r in rows]
    if len(keys) != len(set(keys)):
        raise ValueError("В таблице потока повторяются ключи окон")


def hourly(rows, day):
    """For TQBR each SECID is one entity, even across multiple windows."""
    result = {}
    for row in rows:
        if row["start"][:10] != str(day):
            continue
        key = (row["start"][:13], row["SECID"])
        values = result.setdefault(key, [0, 0, 0])
        values[0] += int(row["events"])
        values[1] = max(values[1], int(row["entities"]))
        values[2] += int(row["qty_sum"])
    return result


def compare(day, table="events_rt"):
    rows = table_rows(table)
    assert_unique(rows)
    rt = hourly(rows, day)
    batch, _ = lr5.duck(f"""SELECT strftime(event_hour, '%Y-%m-%d %H') AS hour, SECID,
        events, entities, qty_sum FROM lake.clean.events_hourly WHERE event_date = DATE '{day}'""")
    expected = {(r["hour"], r["SECID"]): [r["events"], r["entities"], r["qty_sum"]] for r in batch}
    if not rt or not expected:
        raise ValueError("Нужны непустые результаты обоих путей за одни сутки")
    differences = [{"hour": key[0], "SECID": key[1], "batch": expected.get(key), "stream": rt.get(key)}
                   for key in sorted(rt.keys() | expected.keys()) if rt.get(key) != expected.get(key)]
    result = save("compare_" + str(day), {"day": str(day), "table": table, "batch_groups": len(expected),
        "stream_groups": len(rt), "different_groups": len(differences), "differences": differences,
        "stream_first_window": min(r["start"] for r in rows),
        "stream_last_window": max(r["end"] for r in rows),
        "note": "Проверь полноту Kafka, закрытие последнего окна, поздние события и повторы event_key"})
    update_notes("compare", json.dumps(result, ensure_ascii=False, indent=2))
    return result


def dashboard():
    env = environment()
    existing = json.loads((ROOT / "data/lr5/dashboard.json").read_text())
    payload = {"adminPassword": env.get("LR5_BI_PASSWORD", "student"), "existing": existing,
               "template": json.loads((ROOT / "conf/datalens/ql_column.json").read_text())}
    code = (ROOT / "jobs/lr8_dashboard.cjs").read_text()
    result = json.loads(compose("exec", "-T", "bi", "node", "-e", code, input=json.dumps(payload)))
    result["url"] = "http://localhost:" + env.get("PORT_BI", "8088") + "/dashboards/" + existing["dashboardId"]
    return save("dashboard", result)


def status():
    return {"flink": api("/jobs/overview"),
            "saved_jobs": [p.stem for p in OUT.glob("*.json")
                           if isinstance(json.loads(p.read_text()), dict) and "job_id" in json.loads(p.read_text())]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    for cmd in ("configure", "status", "view", "dashboard"):
        sub.add_parser(cmd)
    sub.add_parser("latency").add_argument("day", type=date.fromisoformat)
    comparison = sub.add_parser("compare")
    comparison.add_argument("day", type=date.fromisoformat)
    comparison.add_argument("--replay", action="store_true")
    for cmd in ("start", "checkpoint", "recover", "cancel"):
        sub.add_parser(cmd).add_argument("--name", default="live")
    args = parser.parse_args()
    if args.command == "compare":
        table = read("replay_case")["config"]["table"] if args.replay else "events_rt"
        result = compare(args.day, table)
    elif args.command == "latency":
        result = latency(args.day)
    elif args.command == "recover":
        result = start(args.name, checkpoint=read(args.name + "_checkpoint")["path"])
    elif args.command in ("start", "checkpoint", "cancel"):
        result = globals()[args.command](args.name)
    else:
        result = globals()[args.command]()
    print(json.dumps(result, ensure_ascii=False, indent=2, default=str))


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        raise SystemExit("ERROR: " + redact(str(exc))) from None
