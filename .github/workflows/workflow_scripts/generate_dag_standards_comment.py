#!/usr/bin/env python3
"""
Deprecated wrapper — use pr_dag_analysis.py for PR comments.

Kept for local scripts that still call this path.
"""

import subprocess
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[3]
ANALYSIS = REPO_ROOT / ".github/workflows/workflow_scripts/pr_dag_analysis.py"


def main() -> int:
    cmd = [sys.executable, str(ANALYSIS), *sys.argv[1:]]
    result = subprocess.run(cmd, cwd=REPO_ROOT)
    # Legacy output filename for older workflow references
    src = REPO_ROOT / "dag_pr_analysis_comment.md"
    dst = REPO_ROOT / "dag_standards_comment.md"
    if src.exists():
        dst.write_text(src.read_text(encoding="utf-8"), encoding="utf-8")
    return result.returncode


if __name__ == "__main__":
    raise SystemExit(main())
