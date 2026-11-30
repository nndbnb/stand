"""Daily maintenance of the live table. Runs only while the lab8 profile is up."""
import argparse
import json
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path


def maintain():
    from aggregate import session
    spark = session()
    try:
        table = "lake.clean.events_rt"
        if not spark.catalog.tableExists(table):
            return False
        spark.sql("CALL lake.system.rewrite_data_files(table => 'clean.events_rt')").collect()
        snapshots = spark.table(table + ".snapshots").orderBy("committed_at").collect()
        # Protect the last sink commit and any explicitly exported recovery checkpoint.
        # Expiration must retain enough snapshots, including later compaction snapshots.
        live_checkpoint = Path("/opt/lr8/live_checkpoint.json")
        saved = json.loads(live_checkpoint.read_text()) if live_checkpoint.exists() else None
        sink_indices = [i for i, s in enumerate(snapshots) if (s.summary or {}).get("flink.job-id")]
        if not sink_indices:
            raise ValueError("В таблице нет снимка с flink.job-id; устаревание отложено")
        latest_sink = max(sink_indices)
        exported = [i for i, s in enumerate(snapshots)
                    if saved and (s.summary or {}).get("flink.job-id") == saved["job_id"]]
        earliest_protected = min([latest_sink] + exported)
        retain = max(10, len(snapshots) - earliest_protected)
        cutoff = (datetime.now(timezone.utc) - timedelta(days=7)).strftime("%Y-%m-%d %H:%M:%S")
        spark.sql(f"""CALL lake.system.expire_snapshots(table => 'clean.events_rt',
            older_than => TIMESTAMP '{cutoff}', retain_last => {retain})""").collect()
        print(json.dumps({"maintenance_utc": datetime.now(timezone.utc).isoformat(),
                          "retain_last": retain, "cutoff_utc": cutoff}), flush=True)
        return True
    finally:
        spark.stop()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--watch", action="store_true")
    args = parser.parse_args()
    mark = Path("/home/spark/lr8/last-success.txt")
    while True:
        today = datetime.now(timezone.utc).date().isoformat()
        done = mark.exists() and mark.read_text().strip() == today
        try:
            ready = Path("/opt/lr8/live.json").exists()
            if ready and not done and maintain():
                mark.parent.mkdir(parents=True, exist_ok=True)
                mark.write_text(today + "\n")
        except Exception as exc:
            # Do not print catalog credentials from Java exceptions into Docker logs.
            print(json.dumps({"maintenance": "retry", "error_type": type(exc).__name__}), flush=True)
            if not args.watch:
                raise SystemExit(1) from None
        if not args.watch:
            break
        time.sleep(60 if not mark.exists() else 300)


if __name__ == "__main__":
    main()
