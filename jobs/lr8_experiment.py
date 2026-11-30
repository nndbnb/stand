"""Контролируемые опыты на копиях реальных MOEX-событий, отдельные темы/таблицы."""
import argparse
import copy
import json
import os
import sys
import time
import uuid
from datetime import date, datetime, timedelta
from pathlib import Path
from unittest.mock import patch
from urllib.parse import urlencode

import lr8


def wait_for(check, description, timeout=300):
    started = time.monotonic()
    deadline = started + timeout
    reported = started
    print(description + "…", file=sys.stderr, flush=True)
    while time.monotonic() < deadline:
        result = check()
        if result:
            return result
        if time.monotonic() - reported >= 30:
            print(f"Ожидание {int(time.monotonic() - started)} с: {description}", file=sys.stderr, flush=True)
            reported = time.monotonic()
        time.sleep(3)
    raise TimeoutError(description + ". Проверь Flink UI :8083, job exceptions и checkpoint errors")


def publisher(topic):
    sys.path.insert(0, str(lr8.ROOT / "collector/src"))
    from broker_stream import Publisher
    env = lr8.environment()
    with patch.dict(os.environ, {"BROKER_BOOTSTRAP": "localhost:" + env.get("PORT_BROKER", "9092"),
                                "REGISTRY_URL": "http://localhost:" + env.get("PORT_REGISTRY", "8081")}):
        return Publisher(topic)


def record(sample, moment, key):
    row = copy.deepcopy(sample)
    row["event_time"] = moment.isoformat()
    row["received_at"] = datetime.now(lr8.UTC).isoformat()
    row["event_key"] = key
    return row


def watermark(job_id):
    values = []
    job = lr8.api("/jobs/" + job_id)
    if job["state"] in ("FAILED", "CANCELED", "FINISHED"):
        error = lr8.api("/jobs/" + job_id + "/exceptions").get("root-exception", "")
        raise RuntimeError(f"Задание {job_id}: {job['state']}. {error[:1500]}")
    for vertex in job["vertices"]:
        for index in range(vertex["parallelism"]):
            endpoint = f"/jobs/{job_id}/vertices/{vertex['id']}/subtasks/{index}/metrics"
            available = lr8.api(endpoint)
            names = [m["id"] for m in available
                     if m["id"].endswith(("currentInputWatermark", "currentOutputWatermark"))]
            if not names:
                continue
            metrics = lr8.api(endpoint + "?" + urlencode({"get": ",".join(names)}))
            for metric in metrics:
                try:
                    value = int(metric["value"])
                except (ValueError, TypeError):
                    continue
                # Exclude uninitialized Long.MIN_VALUE and end-of-input Long.MAX_VALUE.
                if 0 < value < 253402300799999:
                    values.append(value)
    return min(values) if values else None


def setup(day, kind):
    import lr6
    sample = next((row for row in lr8.raw_events(day)
                   if row.get("SECID") and row.get("BOARDID") == "TQBR"
                   and row.get("source") == "moex" and row.get("QTY") is not None), None)
    if sample is None:
        raise ValueError("Нет реального события с QTY за выбранный день")
    policy = lr8.read("latency")
    token = uuid.uuid4().hex[:12]
    name = kind + "_" + token
    topic = "moex.tqbr.replay.lr8." + token
    lr6.register(topic)
    config = {"name": "lr8_" + name, "table": "events_rt_" + name, "topic": topic,
              "window_seconds": policy["window_seconds"], "watermark_seconds": policy["watermark_seconds"]}
    state = lr8.start(name, config=config)
    wait_for(lambda: lr8.api("/jobs/" + state["job_id"])["state"] == "RUNNING", "Задание не стало RUNNING")
    moment = lr8.stamp(sample["event_time"])
    seconds = config["window_seconds"]
    base = datetime.fromtimestamp(int(moment.timestamp()) // seconds * seconds, tz=lr8.UTC)
    case = {"name": name, "config": config, "sample": sample, "base": base.isoformat(),
            "created_utc": datetime.now(lr8.UTC).isoformat()}
    lr8.save(kind + "_case", case)
    return case


def push(case, rows):
    publisher(case["config"]["topic"]).send(rows, "BOARDID")


def wait_checkpoint(name, since_ms):
    job_id = lr8.read(name)["job_id"]

    def completed():
        latest = lr8.api("/jobs/" + job_id + "/checkpoints").get("latest", {}).get("completed")
        return latest if latest and latest["trigger_timestamp"] > since_ms else None

    wait_for(completed, "Не завершён checkpoint после отправки", timeout=420)
    return lr8.checkpoint(name)


def wait_consumed(case, count):
    import lr6
    group = "lr8-" + case["config"]["name"]

    def committed():
        text = lr6.cli("consumer-groups", "--describe", "--group", group)
        offsets = []
        for line in text.splitlines():
            fields = line.split()
            if len(fields) >= 5 and fields[0] == group and fields[1] == case["config"]["topic"]:
                if fields[3].isdigit():
                    offsets.append(int(fields[3]))
        return {"committed_offsets": offsets, "minimum_consumed": count} if sum(offsets) >= count else None

    return wait_for(committed, "Flink не подтвердил смещения Kafka после checkpoint", timeout=420)


def late(day, resume=False):
    case = lr8.read("late_case") if resume else setup(day, "late")
    if resume and case.get("late_started"):
        raise ValueError("Отправка позднего события уже начиналась; проверь late_result.json и журнал задания")
    config, sample = case["config"], case["sample"]
    base = lr8.stamp(case["base"])
    win = config["window_seconds"]
    delay = config["watermark_seconds"]
    # The normal event closes the first window and leaves a later window open.
    first = record(sample, base + timedelta(seconds=1), "lr8-first-" + case["name"])
    advance = base + timedelta(seconds=win + delay + 2)
    if not resume:
        push(case, [first, record(sample, advance, "lr8-advance-" + case["name"])])
    before = wait_for(lambda: lr8.table_rows(config["table"]), "Первое окно не записано")
    wm = wait_for(lambda: watermark(lr8.read(case["name"])["job_id"]), "Watermark не продвинулся")
    # Copy a real event with event time exactly two window lengths behind the observed watermark.
    late_time = datetime.fromtimestamp(wm / 1000, lr8.UTC) - timedelta(seconds=2 * win)
    late_key = "lr8-late-" + case["name"]
    before_target = [r for r in before if r["start"] <= late_time.strftime("%Y-%m-%d %H:%M:%S") < r["end"]]
    sent_ms = int(time.time() * 1000)
    case["late_started"] = True
    lr8.save("late_case", case)
    push(case, [record(sample, late_time, late_key)])
    wait_checkpoint(case["name"], sent_ms)
    consumed = wait_consumed(case, 3)
    after = lr8.table_rows(config["table"])
    lr8.assert_unique(after)
    target = [r for r in after if r["start"] <= late_time.strftime("%Y-%m-%d %H:%M:%S") < r["end"]]
    if target != before_target:
        raise ValueError("Позднее событие изменило уже закрытое окно")
    result = lr8.save("late_result", {"name": case["name"], "topic": config["topic"],
        "table": config["table"], "event_key": late_key, "late_event_time": late_time.isoformat(),
        "observed_watermark_ms": wm, "window_seconds": win, "watermark_seconds": delay,
        "target_before": before_target, "target_after": target, "late_ignored": True, **consumed})
    lr8.update_notes("late", json.dumps(result, ensure_ascii=False, indent=2))
    lr8.cancel(case["name"])
    return result


def recovery_prepare(day):
    case = setup(day, "recovery")
    base = lr8.stamp(case["base"])
    sent_ms = int(time.time() * 1000)
    first = record(case["sample"], base + timedelta(seconds=1), "lr8-recovery-a-" + case["name"])
    push(case, [first])
    wait_checkpoint(case["name"], sent_ms)
    wait_consumed(case, 1)
    saved = lr8.checkpoint(case["name"])
    rows = lr8.table_rows(case["config"]["table"])
    if rows:
        raise ValueError("Контрольное окно неожиданно закрылось до остановки")
    case.update({"checkpoint": saved, "before": rows, "first_key": first["event_key"]})
    lr8.save("recovery_case", case)
    # Retain a checkpoint of the real-time job too, before bringing the profile down.
    live = lr8.checkpoint("live")
    return {"experiment": case["name"], "experiment_checkpoint": saved, "live_checkpoint": live,
            "next": "bash scripts/lr8_restart.sh"}


def recovery_finish():
    case = lr8.read("recovery_case")
    config = case["config"]
    state = lr8.read(case["name"])
    if state.get("checkpoint") != case["checkpoint"]["path"]:
        raise ValueError("Опыт должен быть восстановлен из сохранённого checkpoint")
    base = lr8.stamp(case["base"])
    second = record(case["sample"], base + timedelta(seconds=2), "lr8-recovery-b-" + case["name"])
    advance = base + timedelta(seconds=config["window_seconds"] + config["watermark_seconds"] + 3)
    if case.get("finish_sent"):
        raise ValueError("Завершающие события уже отправлены; результат смотри в recovery_result.json")
    # Mark first so a partially successful producer retry cannot silently double the experiment.
    case["finish_sent"] = True
    lr8.save("recovery_case", case)
    push(case, [second, record(case["sample"], advance, "lr8-recovery-close-" + case["name"])])
    rows = wait_for(lambda: lr8.table_rows(config["table"]), "Окно после восстановления не закрыто")
    lr8.assert_unique(rows)
    target = [r for r in rows if r["start"] == base.strftime("%Y-%m-%d %H:%M:%S")
              and r["SECID"] == second["SECID"]]
    expected_qty = 2 * int(second["QTY"])
    if len(target) != 1 or int(target[0]["events"]) != 2 or int(target[0]["qty_sum"]) != expected_qty:
        raise ValueError("Ожидались одна группа, два события и удвоенная QTY: " + str(target))
    live_rows = lr8.table_rows("events_rt")
    lr8.assert_unique(live_rows)
    result = lr8.save("recovery_result", {"checkpoint": case["checkpoint"], "table": config["table"],
        "window": target[0], "expected_events": 2, "expected_qty_sum": expected_qty,
        "live_windows_unique": True, "restored_job_id": state["job_id"], "passed": True})
    lr8.update_notes("recovery", json.dumps(result, ensure_ascii=False, indent=2))
    lr8.cancel(case["name"])
    return result


def replay_day(day):
    case = setup(day, "replay")
    send = publisher(case["config"]["topic"])
    batch = []
    count = 0
    keys = set()
    sample = None
    for received_day in (day, day + timedelta(days=1)):
        for row in lr8.raw_events(received_day):
            try:
                if lr8.stamp(row["event_time"]).date() != day:
                    continue
            except (ValueError, KeyError, TypeError):
                continue
            sample = row
            keys.add(row["event_key"])
            batch.append(row)
            count += 1
            if len(batch) >= 500:
                send.send(batch, "BOARDID")
                batch.clear()
    if batch:
        send.send(batch, "BOARDID")
    if sample is None:
        raise ValueError("Нет событий выбранных суток")
    next_day = datetime.combine(day + timedelta(days=1), datetime.min.time(), lr8.UTC)
    marker_time = next_day + timedelta(seconds=case["config"]["watermark_seconds"]
                                      + case["config"]["window_seconds"] + 1)
    sent_ms = int(time.time() * 1000)
    send.send([record(sample, marker_time, "lr8-replay-close-" + case["name"])], "BOARDID")
    wait_for(lambda: (watermark(lr8.read(case["name"])["job_id"]) or 0) >= next_day.timestamp() * 1000,
             "Watermark не закрыл сутки воспроизведения", timeout=600)
    wait_checkpoint(case["name"], sent_ms)
    consumed = wait_consumed(case, count + 1)
    result = lr8.save("replay_result", {"day": str(day), "name": case["name"],
        "table": case["config"]["table"], "topic": case["config"]["topic"],
        "sent": count, "distinct_event_keys": len(keys), "repeated_keys": count - len(keys), **consumed,
        "closing_marker_event_time": marker_time.isoformat(),
        "note": "Порядок файлов raw сохранён, воспроизведение ускорено; профиль lateness отличается от живого потока"})
    comparison = lr8.compare(day, case["config"]["table"])
    lr8.cancel(case["name"])
    return {**result, "comparison": comparison}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    sub = p.add_subparsers(dest="command", required=True)
    for name in ("late", "recovery-prepare", "replay-day"):
        command = sub.add_parser(name)
        command.add_argument("day", type=date.fromisoformat)
        if name == "late":
            command.add_argument("--resume", action="store_true", help="продолжить существующий опыт до отправки late")
    sub.add_parser("recovery-finish")
    args = p.parse_args()
    if args.command == "late":
        value = late(args.day, resume=args.resume)
    elif args.command == "recovery-finish":
        value = recovery_finish()
    else:
        value = {"recovery-prepare": recovery_prepare, "replay-day": replay_day}[args.command](args.day)
    print(json.dumps(value, ensure_ascii=False, indent=2, default=str))


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        raise SystemExit("ERROR: " + lr8.redact(str(exc))) from None
