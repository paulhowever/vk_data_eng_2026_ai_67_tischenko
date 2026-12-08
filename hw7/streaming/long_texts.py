import json

from . import config, model

TOP = 20


def main():
    batch = [json.loads(line) for line in config.BATCH_FILE.read_text(encoding="utf-8").splitlines()]
    longest = sorted(batch, key=lambda row: (-len(row["description"]), row["vacancy_id"]))[:TOP]
    cat = config.catalog()
    silver = cat.load_table(config.SILVER).scan(selected_fields=("vacancy_id", "schedule")).to_arrow().to_pylist()
    schedule = {row["vacancy_id"]: row["schedule"] for row in silver}
    model.ask("Ответь JSON.", model.FORMAT_SCHEMA)
    print(f"model {config.MODEL}, chunk size {config.CHUNK_CHARS} chars, {TOP} longest vacancies of the batch")
    print(f"{'vacancy_id':>10} {'chars':>5} {'ch':>2}  {'format whole':<11} {'format chunks':<11} {'chg':<3} "
          f"{'grade whole':<11} {'grade chunks':<11} {'t whole':>7} {'t chunks':>8}  hh.ru schedule")
    rows = []
    for row in longest:
        whole = model.decide(row["name"], row["description"], chunked=False)
        parts = model.decide(row["name"], row["description"], chunked=True)
        changed = whole["work_format"] != parts["work_format"]
        rows.append({"vacancy_id": row["vacancy_id"], "chars": len(row["description"]), "chunks": parts["chunks"],
                     "format_whole": whole["work_format"], "format_chunks": parts["work_format"],
                     "grade_whole": whole["grade"], "grade_chunks": parts["grade"],
                     "ms_whole": whole["latency_ms"], "ms_chunks": parts["latency_ms"],
                     "schedule": schedule.get(row["vacancy_id"]),
                     "format_per_chunk": [a["work_format"] for a in parts["format_answers"]]})
        print(f"{row['vacancy_id']:>10} {len(row['description']):>5} {parts['chunks']:>2}  "
              f"{whole['work_format']:<11} {parts['work_format']:<11} {'yes' if changed else '':<3} "
              f"{whole['grade']:<11} {parts['grade']:<11} {whole['latency_ms'] / 1000:>6.1f}s {parts['latency_ms'] / 1000:>7.1f}s  "
              f"{schedule.get(row['vacancy_id'])}", flush=True)

    changed_format = sum(r["format_whole"] != r["format_chunks"] for r in rows)
    changed_grade = sum(r["grade_whole"] != r["grade_chunks"] for r in rows)
    t_whole = sum(r["ms_whole"] for r in rows) / 1000
    t_chunks = sum(r["ms_chunks"] for r in rows) / 1000
    remote = [r for r in rows if r["schedule"] == "Удаленная работа"]
    print(f"\nwork_format changed in {changed_format} of {TOP}; grade changed in {changed_grade} of {TOP}")
    print(f"time: whole text {t_whole:.1f} s ({t_whole / TOP:.2f} s/vacancy), chunks {t_chunks:.1f} s "
          f"({t_chunks / TOP:.2f} s/vacancy), x{t_chunks / t_whole:.2f}")
    print(f"vacancies with hh.ru schedule 'Удаленная работа': {len(remote)}; answered 'удалённо': "
          f"whole {sum(r['format_whole'] == 'удалённо' for r in remote)}, "
          f"chunks {sum(r['format_chunks'] == 'удалённо' for r in remote)}")
    for name in ("format_whole", "format_chunks"):
        counts = {}
        for r in rows:
            counts[r[name]] = counts.get(r[name], 0) + 1
        print(f"  {name}: {dict(sorted(counts.items()))}")
    (config.RESULTS / "long_texts.json").write_text(json.dumps(rows, ensure_ascii=False, indent=1), encoding="utf-8")


if __name__ == "__main__":
    main()
