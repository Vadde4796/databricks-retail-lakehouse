"""Offline checks for every pull request. They need no workspace and no credentials.

1. Python, YAML and dashboard files can be parsed.
2. Every job schedule and file-arrival trigger is paused.
3. No credentials, email addresses, workspace addresses or personal folders in any tracked file.
"""
import ast
import json
import re
import subprocess
import sys
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent.parent
PRIVATE = {
    "Databricks token": r"dapi[0-9a-f]{16,}",
    "private key": r"-----BEGIN [A-Z ]*PRIVATE KEY-----",
    "password or secret": r"(?i)(?:password|client_secret|account_?key)[\"']?\s*[:=]\s*[\"']?[\w+/=~.-]{12,}",
    "workspace address": r"adb-\d{6,}",
    "email address": r"[\w.+-]+@(?!example\.com\b)[\w-]+\.[a-z]{2,}",
    "personal folder": r"[A-Za-z]:\\Users\\\w+",
}


def problems_in(path: Path, text: str) -> list[str]:
    found = []
    try:
        if path.suffix == ".py":
            ast.parse(text)
        elif path.suffix == ".json":
            json.loads(text)
        elif path.suffix in (".yml", ".yaml"):
            jobs = ((yaml.safe_load(text) or {}).get("resources") or {}).get("jobs") or {}
            for name, job in jobs.items():
                for key in ("schedule", "trigger"):
                    if key in job and job[key].get("pause_status") != "PAUSED":
                        found.append(f"job {name}: {key} is not PAUSED")
                if "continuous" in job:
                    found.append(f"job {name}: continuous jobs are not allowed")
    except (SyntaxError, ValueError, yaml.YAMLError) as error:
        found.append(f"cannot be parsed: {error}")
    for label, pattern in PRIVATE.items():
        for match in re.finditer(pattern, text):
            line = text.count("\n", 0, match.start()) + 1
            found.append(f"line {line}: looks like a {label}")   # never print the value itself
    return found


def main() -> int:
    listed = subprocess.run(["git", "ls-files", "-z"], cwd=ROOT, capture_output=True, check=True).stdout
    files = [name for name in listed.decode("utf-8").split("\0") if name]
    failures = 0
    for name in files:
        try:
            text = (ROOT / name).read_text(encoding="utf-8")
        except UnicodeDecodeError:
            continue   # images
        for problem in problems_in(ROOT / name, text):
            failures += 1
            print(f"{name}: {problem}")
    print(f"{len(files)} files checked, {failures} problem(s)")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
