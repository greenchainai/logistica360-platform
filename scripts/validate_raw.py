import argparse, json, sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lib"))
from data_validation import validate_raw


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--root", default=str(Path(__file__).resolve().parents[1]))
    p.add_argument("--report", default="build/raw_validation.json")
    p.add_argument("--include-scenarios", action="store_true")
    a = p.parse_args()
    report = validate_raw(a.root, a.include_scenarios)
    out = Path(a.report)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(
        json.dumps(
            {k: v for k, v in report.items() if k not in ["publications", "errors"]},
            indent=2,
        )
    )
    if report["quality"] == "REVIEW":
        raise SystemExit(1)


if __name__ == "__main__":
    main()
