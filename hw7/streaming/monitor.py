import argparse
import csv
import subprocess
import time

from pyiceberg.exceptions import NoSuchTableError

from . import config

FIELDS = ["time", "vacancies_end", "decision_committed", "decision_lag", "answers_end", "sink_committed",
          "sink_lag", "iceberg_rows", "end_to_end_lag"]


def group_offsets(group):
    output = subprocess.run(
        ["docker", "exec", config.KAFKA_CONTAINER, "/opt/kafka/bin/kafka-consumer-groups.sh",
         "--bootstrap-server", "localhost:9092", "--describe", "--group", group],
        capture_output=True, text=True,
    ).stdout
    for line in output.splitlines():
        parts = line.split()
        if len(parts) >= 6 and parts[0] == group:
            current = int(parts[3]) if parts[3].isdigit() else 0
            return current, int(parts[4]), int(parts[5]) if parts[5].lstrip("-").isdigit() else int(parts[4])
    return 0, 0, 0


def iceberg_rows(cat):
    try:
        table = cat.load_table(config.ANSWERS_TABLE)
    except NoSuchTableError:
        return 0
    snapshot = table.current_snapshot()
    return int(snapshot.summary["total-records"]) if snapshot else 0


def parse_args(argv=None):
    parser = argparse.ArgumentParser(prog="python -m streaming.monitor")
    parser.add_argument("--every", type=float, default=10.0)
    parser.add_argument("--out", default=str(config.LOGS / "lag.csv"))
    return parser.parse_args(argv)


def main(argv=None):
    args = parse_args(argv)
    cat = config.catalog()
    with open(args.out, "w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=FIELDS)
        writer.writeheader()
        while True:
            d_current, d_end, d_lag = group_offsets(config.GROUP_DECISION)
            s_current, s_end, s_lag = group_offsets(config.GROUP_SINK)
            rows = iceberg_rows(cat)
            row = {"time": config.now_iso(), "vacancies_end": d_end, "decision_committed": d_current,
                   "decision_lag": d_lag, "answers_end": s_end, "sink_committed": s_current, "sink_lag": s_lag,
                   "iceberg_rows": rows, "end_to_end_lag": d_end - rows}
            writer.writerow(row)
            handle.flush()
            print(" ".join(f"{k}={v}" for k, v in row.items()), flush=True)
            time.sleep(args.every)


if __name__ == "__main__":
    main()
