"""End-to-end run: data, two batches, serving, security, drills, extensions, evidence.

    PYTHONPATH=src python -m carebridge.run_all
"""
import argparse, csv, json, shutil, time
from datetime import datetime, timedelta, timezone
from pathlib import Path

from . import drills, extensions, security, serving
from .core import ROOT, Lake
from .generate import generate
from .pipeline import run_batch


def write_json(path, obj):
    path.write_text(json.dumps(obj, indent=2, default=str) + "\n")


def write_csv(path, rows):
    with path.open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]), lineterminator="\n")
        w.writeheader()
        w.writerows(rows)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--scale", type=float, default=1.0)
    ap.add_argument("--env", default="dev")
    ap.add_argument("--skip-drills", action="store_true")
    args = ap.parse_args()
    data, root, work, ev = ROOT / "data", ROOT / "lake/main", ROOT / "lake/work", ROOT / "evidence"
    for p in (ROOT / "lake", ev):
        shutil.rmtree(p, ignore_errors=True)
    ev.mkdir()
    work.mkdir(parents=True)

    generate(data, scale=args.scale)
    lake = Lake(root, args.env)
    timings, day1 = [], None
    for day, ingest_date, load in (("day1", "2026-12-27", "full"), ("day2", "2026-12-28", "incremental")):
        start = time.perf_counter()
        state = run_batch(lake, data / day, day, ingest_date)
        timings.append({"batch": day, "load": load, "seconds": round(time.perf_counter() - start, 1),
                        "rows_extracted": sum(i["rows"] for i in state["ingest"].values())})
        print(f"{day} published", timings[-1], flush=True)
        if day == "day1":
            write_json(ev / "watermarks_after_day1.json", lake.state("watermarks"))
            shutil.copytree(root, work / "day1_snapshot")
            day1 = Lake(work / "day1_snapshot", args.env)
    write_json(ev / "watermarks_after_day2.json", lake.state("watermarks"))
    write_json(ev / "full_vs_incremental.json", timings)  # extension G

    db = serving.load(lake)
    write_json(ev / "query_row_counts.json", serving.run_queries(db, ev / "queries"))
    write_json(ev / "security_denials.json", security.demonstrate(db))

    write_csv(ev / "scorecard.csv", [c for d in ("day1", "day2") for c in lake.state(f"batch_{d}")["scorecards"]])
    write_csv(ev / "reconciliation.csv", lake.read_log("reconciliation"))
    write_csv(ev / "billing_corrections.csv", lake.read_log("billing_corrections"))
    write_csv(ev / "pipeline_runs.csv", [{k: r.get(k) for k in ("run_id", "batch_id", "source", "start", "end",
              "status", "rows_read", "rows_written", "error")} for r in lake.read_log("pipeline_runs")])
    quarantine = lake.rows("quarantine/records")
    write_csv(ev / "quarantine.csv", [{k: r[k] for k in ("batch_id", "entity", "source", "record_key", "reasons",
              "source_file", "status")} for r in quarantine])
    scd = [r for r in lake.rows("silver/dim_patient") if r["patient_id"] in ("P000001", "P000002", "P999001")]
    write_csv(ev / "scd2_patient_history.csv", [{k: r[k] for k in ("patient_id", "city", "source_sequence",
              "operation", "effective_from", "effective_to", "current_flag", "is_deleted")}
              for r in sorted(scd, key=lambda r: (r["patient_id"], r["source_sequence"]))])

    if not args.skip_drills:
        drills.run_all(day1, lake, data, work, ev / "drills")
        ext = {"A_config_only_onboarding": extensions.onboarding(lake, data, work),
               "B_C_time_travel_cdf": extensions.time_travel_and_cdf(lake),
               "D_optimise": extensions.optimise(lake, work),
               "performance_broadcast_join": extensions.broadcast_join(lake),
               "E_lineage": extensions.lineage(lake),
               "H_freshness_now": extensions.alerts(lake),
               "H_freshness_in_30h_simulated": extensions.alerts(
                   drills.clone(lake, work, "xh"), datetime.now(timezone.utc) + timedelta(hours=30))}
        write_json(ev / "extensions.json", ext)
    print("Done. Evidence in evidence/")


if __name__ == "__main__":
    main()
