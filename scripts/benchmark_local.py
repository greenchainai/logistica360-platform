"""Fresh SQLite reference run, timings per publication, temporary outputs only."""

import argparse, json, sys, tempfile, time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lib"))
from logistica360 import Engine, ENTITIES


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--report", default="build/benchmark_local.json")
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[1]
    cfg = json.loads((root / "config/config.local.example.json").read_text())
    with tempfile.TemporaryDirectory() as temp:
        cfg.update(
            local_source_root=str(root),
            sqlite_path=str(Path(temp) / "db"),
            landing_root=str(Path(temp) / "landing"),
        )
        engine = Engine(cfg)
        started = time.perf_counter()
        durations = []
        try:
            for publication in cfg["export_paths"]:
                before = time.perf_counter()
                engine.run(publication)
                durations.append(
                    {
                        "publication": publication,
                        "seconds": time.perf_counter() - before,
                    }
                )
            gold_audits = [
                r
                for r in engine.store.read("control.load_audit")
                if r["layer"] == "gold" and r["status"] == "SUCCESS"
            ]
            candidates = sum(r["rows_received"] for r in gold_audits)
            complete_candidates = sum(r["rows_target_total"] for r in gold_audits)
            report = {
                "backend": "SQLite local reference; not Fabric",
                "seconds": time.perf_counter() - started,
                "publications": durations,
                "silver_keys": {e: engine.store.count("silver." + e) for e in ENTITIES},
                "gold_mode": cfg.get("gold_mode", "incremental"),
                "gold_candidates": candidates,
                "full_reference_candidate_count": complete_candidates,
                "gold_candidate_reduction_fraction": 1
                - candidates / complete_candidates,
                "candidate_count_note": "Complete reference derived from each target count: this dataset has no physical deletes and full Gold keys match Silver. Not a measurement of bytes scanned.",
                "gold_business_updates": sum(r["rows_updated"] for r in gold_audits),
                "gold_inserts": sum(r["rows_inserted"] for r in gold_audits),
                "samples": 1,
                "limitation": "Single run in this machine; not a capacity or production benchmark",
            }
        finally:
            engine.store.close()
    out = Path(args.report)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, indent=2))
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
