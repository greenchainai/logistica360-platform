"""Validate and optionally commit/push one immutable publication. Never force-push."""

import argparse, csv, hashlib, io, json, subprocess, sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lib"))
from logistica360 import EXPECTED


def git(repo, *args):
    return subprocess.run(
        ["git", "-C", str(repo), *args], check=True, capture_output=True, text=True
    ).stdout.strip()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--repo", type=Path, required=True)
    parser.add_argument("--publication", required=True)
    parser.add_argument("--commit", action="store_true")
    parser.add_argument("--push", action="store_true")
    args = parser.parse_args()
    repo = args.repo.resolve()
    relative = Path(args.publication)
    if (
        relative.is_absolute()
        or ".." in relative.parts
        or relative.parts[:2] != ("data", "raw")
    ):
        parser.error("Publication must be under data/raw")
    folder = (repo / relative).resolve()
    if not folder.is_relative_to(repo):
        parser.error("Path escapes repository")
    if args.push and not args.commit:
        parser.error("--push requires --commit")
    manifest = json.loads((folder / "manifest.json").read_text())
    files = manifest["files"]
    if len(files) != 6 or {f["file"] for f in files} != {e + ".csv" for e in EXPECTED}:
        raise ValueError("Six unique entity files required")
    for entry in files:
        raw = (folder / entry["file"]).read_bytes()
        reader = csv.DictReader(io.StringIO(raw.decode("utf-8-sig")))
        if (
            hashlib.sha256(raw).hexdigest() != entry["sha256"]
            or reader.fieldnames != EXPECTED[Path(entry["file"]).stem]
        ):
            raise ValueError("File integrity or header mismatch")
        if sum(1 for _ in reader) != entry["rows"]:
            raise ValueError("Record count mismatch")
    if not args.commit:
        print("VALIDATED. No Git changes. Add --commit, and optionally --push.")
        return
    # An existing tracked publication cannot be silently edited and republished.
    if git(repo, "ls-files", "--", relative.as_posix()):
        raise ValueError(
            "Publication already tracked; create a new correction publication"
        )
    # Refuse unrelated staged changes so this commit has exactly the intended publication.
    if git(repo, "diff", "--cached", "--name-only"):
        raise ValueError("Unrelated staged changes; use a clean publication checkout")
    git(repo, "add", "--", relative.as_posix())
    git(repo, "commit", "-m", "Publish synthetic data " + relative.as_posix())
    commit = git(repo, "rev-parse", "HEAD")
    if args.push:
        git(repo, "push", "origin", "HEAD")
    print(
        json.dumps(
            {"publication": relative.as_posix(), "commit": commit, "pushed": args.push}
        )
    )


if __name__ == "__main__":
    main()
