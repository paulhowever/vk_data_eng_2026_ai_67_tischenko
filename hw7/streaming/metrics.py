import csv
import re
from datetime import datetime

from . import config

LINE = re.compile(r"^(\S+) offset=(\d+) .* (\d+) ms processed=(\d+)")


def run_stats(path):
    rows = []
    for line in path.read_text(encoding="utf-8").splitlines():
        match = LINE.match(line)
        if match:
            rows.append((datetime.fromisoformat(match[1]), int(match[2]), int(match[3])))
    return rows


def main():
    runs = [run_stats(config.LOGS / f"04_decision_run{i}.txt") for i in (1, 2)]
    starts = []
    for path in (config.LOGS / "04_decision_run1.txt", config.LOGS / "04_decision_run2.txt"):
        first = path.read_text(encoding="utf-8").splitlines()[0]
        starts.append(datetime.fromisoformat(first.split()[0]))
    total, busy = 0, 0.0
    print("decision service throughput")
    for i, (start, rows) in enumerate(zip(starts, runs, strict=True), 1):
        seconds = (rows[-1][0] - start).total_seconds()
        total += len(rows)
        busy += seconds
        print(f"  run {i}: offsets {rows[0][1]}..{rows[-1][1]}, {len(rows)} vacancies in {seconds:.0f} s "
              f"= {len(rows) / seconds * 60:.1f} vacancies/min, mean model time {sum(r[2] for r in rows) / len(rows) / 1000:.2f} s")
    print(f"  total: {total} vacancies in {busy:.0f} s of work (without the 2 min stop) = {total / busy * 60:.1f} vacancies/min")
    wall = (runs[-1][-1][0] - starts[0]).total_seconds()
    print(f"  wall clock from first start to last answer incl. stop: {wall:.0f} s = {total / wall * 60:.1f} vacancies/min")

    with (config.LOGS / "lag.csv").open(encoding="utf-8") as handle:
        samples = list(csv.DictReader(handle))
    lags = [int(s["decision_lag"]) for s in samples]
    e2e = [int(s["end_to_end_lag"]) for s in samples]
    sink = [int(s["sink_lag"]) for s in samples]
    print(f"\nlag samples every 10 s: {len(samples)}")
    print(f"  decision-service LAG (kafka-consumer-groups): max {max(lags)}, mean {sum(lags) / len(lags):.1f}, last {lags[-1]}")
    print(f"  iceberg-sink LAG: max {max(sink)}, mean {sum(sink) / len(sink):.1f}, last {sink[-1]}")
    print(f"  end-to-end lag (vacancies in Kafka - rows in Iceberg): max {max(e2e)}, mean {sum(e2e) / len(e2e):.1f}, last {e2e[-1]}")
    print("\n  time                 vac_end  decision_lag  sink_lag  iceberg_rows  end_to_end")
    for s in samples:
        print(f"  {s['time']}  {s['vacancies_end']:>7}  {s['decision_lag']:>12}  {s['sink_lag']:>8}  "
              f"{s['iceberg_rows']:>12}  {s['end_to_end_lag']:>10}")


if __name__ == "__main__":
    main()
