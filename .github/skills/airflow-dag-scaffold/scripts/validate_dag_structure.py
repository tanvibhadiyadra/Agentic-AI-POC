#!/usr/bin/env python3
"""Lightweight structural checks for new/edited Airflow DAG files."""

import re
import sys
from pathlib import Path

REQUIRED_SNIPPETS = [
    ("email_alert import", r"from\s+custom\.common\.email_alert\s+import\s+.*email_alert"),
    ("on_failure_callback", r"on_failure_callback\s*=\s*email_alert"),
    ("max_active_runs", r"max_active_runs\s*=\s*1"),
    ("provide_context", r"provide_context\s*:\s*True|['\"]provide_context['\"]\s*:\s*True"),
]

FILENAME_PATTERN = re.compile(r"^[a-z0-9_]+\.py$")
LEGACY_HYPHEN_PATTERN = re.compile(r"^[a-z0-9_-]+\.py$")

WARNINGS = []


def check_file(path: Path) -> list[str]:
    errors: list[str] = []
    text = path.read_text(encoding="utf-8")

    if not FILENAME_PATTERN.match(path.name):
        if LEGACY_HYPHEN_PATTERN.match(path.name):
            WARNINGS.append(
                f"{path.name}: legacy hyphenated filename — prefer [a-z0-9_]+.py for new DAGs"
            )
        else:
            errors.append(f"Filename '{path.name}' must match [a-z0-9_]+.py")

    for label, pattern in REQUIRED_SNIPPETS:
        if not re.search(pattern, text):
            errors.append(f"Missing or non-standard: {label}")

    if re.search(r"(password|api_key|secret)\s*=\s*['\"][^'\"]+['\"]", text, re.I):
        errors.append("Possible hardcoded secret — use SSM or Airflow Variables")

    # Heuristic: function definitions should not be absent in non-trivial DAGs
    if "def " not in text and len(text.splitlines()) > 40:
        WARNINGS.append("No functions defined — confirm logic is not at top level")

    return errors


def main() -> int:
    if len(sys.argv) < 2:
        print("Usage: python validate_dag_structure.py DAG/my_dag.py [...]")
        return 1

    exit_code = 0
    for arg in sys.argv[1:]:
        path = Path(arg)
        if not path.exists():
            print(f"ERROR: {path} not found")
            exit_code = 1
            continue
        if "DAG" not in path.parts and "example-dag" not in path.parts:
            WARNINGS.append(f"{path}: not under DAG/ or example-dag/")

        errors = check_file(path)
        if errors:
            exit_code = 1
            print(f"\n{path}:")
            for err in errors:
                print(f"  FAIL: {err}")
        else:
            print(f"OK: {path}")

    for warn in WARNINGS:
        print(f"WARN: {warn}")

    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
