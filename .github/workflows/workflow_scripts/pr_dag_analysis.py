#!/usr/bin/env python3
"""
Generate PR analysis report for changed Airflow DAG files.

Writes dag_pr_analysis_comment.md and exits 1 if blocking issues found.

Environment (optional, set by GitHub Actions):
  PR_NUMBER, PR_TITLE, PR_AUTHOR, GITHUB_SHA
"""

from __future__ import annotations

import os
import re
import subprocess
import sys
from dataclasses import dataclass, field
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[3]
VALIDATOR = REPO_ROOT / ".github/skills/airflow-dag-scaffold/scripts/validate_dag_structure.py"
TOP_LEVEL = REPO_ROOT / ".github/workflows/workflow_scripts/analyze_top_level_code.py"
OWNER_CSV = REPO_ROOT / "DAG/custom/common/dag-owner-mappings.csv"
OUTPUT = Path("dag_pr_analysis_comment.md")

DAG_ID_PATTERNS = [
    re.compile(r"""DAG\s*\(\s*['"]([^'"]+)['"]"""),
    re.compile(r"""dag_id\s*=\s*['"]([^'"]+)['"]"""),
]

SECRET_PATTERN = re.compile(
    r"(password|api_key|secret)\s*=\s*['\"][^'\"]+['\"]", re.I
)
INSERT_PATTERN = re.compile(r"\bINSERT\s+INTO\b", re.I)
COPY_PATTERN = re.compile(r"\bCOPY\s+INTO\b", re.I)


@dataclass
class CheckResult:
    item_id: int
    title: str
    status: str  # PASS, FAIL, WARN, MANUAL
    detail: str = ""


@dataclass
class FileReport:
    path: str
    dag_ids: list[str] = field(default_factory=list)
    checks: list[tuple[str, str, str]] = field(default_factory=list)  # name, status, detail
    blocking: bool = False


def run_cmd(cmd: list[str]) -> tuple[int, str]:
    result = subprocess.run(cmd, cwd=REPO_ROOT, capture_output=True, text=True)
    return result.returncode, ((result.stdout or "") + (result.stderr or "")).strip()


def load_owner_dag_ids() -> set[str]:
    if not OWNER_CSV.exists():
        return set()
    ids: set[str] = set()
    for line in OWNER_CSV.read_text(encoding="utf-8").splitlines()[1:]:
        if not line.strip():
            continue
        dag_id = line.split(",", 1)[0].strip().lower()
        if dag_id:
            ids.add(dag_id)
    return ids


def extract_dag_ids(text: str) -> list[str]:
    found: list[str] = []
    for pattern in DAG_ID_PATTERNS:
        found.extend(pattern.findall(text))
    return list(dict.fromkeys(found))


def top_level_issues(file_path: str) -> list[str]:
    _, out = run_cmd([sys.executable, str(TOP_LEVEL), file_path])
    if "Possible Top Level Code" not in out:
        return []
    issues = []
    for block in out.split("Error ")[1:]:
        if "Line Number:" in block:
            line_m = re.search(r"Line Number:\s*(\d+)", block)
            err_m = re.search(r"Error:\s*(.+)", block)
            if line_m:
                msg = err_m.group(1).strip() if err_m else "top-level expression"
                issues.append(f"line {line_m.group(1)}: {msg[:120]}")
    return issues


def analyze_file(path: str, owner_ids: set[str]) -> FileReport:
    report = FileReport(path=path)
    p = Path(path)
    if not p.is_absolute():
        p = REPO_ROOT / path
    if not p.exists():
        report.checks.append(("file exists", "FAIL", "File not found"))
        report.blocking = True
        return report

    text = p.read_text(encoding="utf-8", errors="replace")
    rel = path.replace("\\", "/")
    report.dag_ids = extract_dag_ids(text)

    def add(name: str, ok: bool, detail: str = "", warn_only: bool = False):
        status = "PASS" if ok else ("WARN" if warn_only else "FAIL")
        report.checks.append((name, status, detail))
        if not ok and not warn_only:
            report.blocking = True

    # Filename
    if re.match(r"^[a-z0-9_]+\.py$", p.name):
        add("file naming ([a-z0-9_]+.py)", True)
    elif re.match(r"^[a-z0-9_-]+\.py$", p.name):
        add("file naming", True, "legacy hyphenated name; prefer underscores for new DAGs", warn_only=True)
    else:
        add("file naming", False, f"invalid name: {p.name}")

    add("email_alert import", bool(re.search(r"from\s+custom\.common\.email_alert\s+import\s+.*email_alert", text)))
    add("on_failure_callback", "on_failure_callback" in text and "email_alert" in text)
    add("on_success_callback", "email_on_success" in text or "email_on_success" in text)
    add("provide_context", bool(re.search(r"provide_context\s*:\s*True|['\"]provide_context['\"]\s*:\s*True", text)))
    add("max_active_runs=1", bool(re.search(r"max_active_runs\s*=\s*1", text)))
    add("retries configured", bool(re.search(r"['\"]retries['\"]\s*:", text)))

    if "DAG/" in rel and not rel.startswith("example-dag/"):
        has_audit = bool(re.search(r"\bAudit\b|snowflake_audit", text, re.I))
        add("audit module import (DAG/)", has_audit, "expected for production DAG paths", warn_only=not has_audit)

    if INSERT_PATTERN.search(text) and not COPY_PATTERN.search(text):
        add("Snowflake COPY vs INSERT", False, "INSERT found without COPY — prefer COPY ingestion", warn_only=True)
    elif COPY_PATTERN.search(text):
        add("Snowflake COPY vs INSERT", True, "COPY present")
    else:
        add("Snowflake COPY vs INSERT", True, "no INSERT/COPY detected — verify manually", warn_only=True)

    add("hardcoded secrets", not SECRET_PATTERN.search(text))

    is_production_dag = rel.startswith("DAG/") and "/custom/" not in rel
    if is_production_dag:
        if report.dag_ids:
            missing = [d for d in report.dag_ids if d.lower() not in owner_ids]
            if missing:
                add(
                    "dag-owner-mappings.csv",
                    False,
                    f"unregistered dag_id(s): {', '.join(missing)}",
                )
            else:
                add("dag-owner-mappings.csv", True, f"registered: {', '.join(report.dag_ids)}")
        else:
            add("dag-owner-mappings.csv", False, "could not parse dag_id from file")

    tl = top_level_issues(path)
    if tl:
        add("top-level code", False, "; ".join(tl[:5]))
    else:
        add("top-level code", True)

    code, val_out = run_cmd([sys.executable, str(VALIDATOR), path])
    if code != 0:
        add("structural validator", False, val_out.replace("\n", " ")[:300])
    else:
        add("structural validator", True)

    return report


def build_checklist_summary(reports: list[FileReport]) -> list[CheckResult]:
    """Map PR template items to aggregate automated status."""
    any_blocking = any(r.blocking for r in reports)

    def agg(check_name: str) -> tuple[str, str]:
        statuses = []
        details = []
        for r in reports:
            for name, st, det in r.checks:
                if name == check_name or check_name in name:
                    statuses.append(st)
                    if det and st != "PASS":
                        details.append(f"`{r.path}`: {det}")
        if any(s == "FAIL" for s in statuses):
            return "FAIL", "; ".join(details[:3])
        if any(s == "WARN" for s in statuses):
            return "WARN", "; ".join(details[:3]) if details else "review recommended"
        if statuses and all(s == "PASS" for s in statuses):
            return "PASS", ""
        return "MANUAL", "not fully automatable"

    items = [
        (1, "Top-level code", "top-level code"),
        (2, "Env / variables (SSM vs Airflow Variables)", None),
        (3, "Snowflake COPY ingestion", "Snowflake COPY vs INSERT"),
        (4, "Storage integration (S3/Snowflake)", None),
        (5, "DAG retries", "retries configured"),
        (6, "Warehouse and roles", None),
        (7, "Concurrency (max_active_runs=1)", "max_active_runs=1"),
        (8, "Code quality (nesting / function size)", None),
        (9, "Modularity (custom/common)", None),
        (10, "No repeated code", None),
        (11, "No hardcoded secrets", "hardcoded secrets"),
        (12, "Exception handling", None),
        (13, "Unused imports", None),
        (14, "Code comments", None),
        (15, "GIT linter (CI)", None),
        (16, "PR description", None),
    ]

    results: list[CheckResult] = []
    for item_id, title, auto_key in items:
        if auto_key:
            status, detail = agg(auto_key)
        else:
            status, detail = "MANUAL", "confirm in PR body / reviewer"
        results.append(CheckResult(item_id, title, status, detail))

    return results


def status_badge(status: str) -> str:
    return {"PASS": "PASS", "FAIL": "FAIL", "WARN": "WARN", "MANUAL": "MANUAL"}.get(status, status)


def main() -> int:
    files = [f for f in sys.argv[1:] if f.strip()]
    pr_number = os.environ.get("PR_NUMBER", "")
    pr_title = os.environ.get("PR_TITLE", "")
    pr_author = os.environ.get("PR_AUTHOR", "")
    sha = os.environ.get("GITHUB_SHA", "")[:7]

    lines: list[str] = [
        "## PR DAG analysis report",
        "",
    ]

    meta = []
    if pr_number:
        meta.append(f"**PR** #{pr_number}")
    if pr_title:
        meta.append(f"**Title:** {pr_title}")
    if pr_author:
        meta.append(f"**Author:** @{pr_author}")
    if sha:
        meta.append(f"**Commit:** `{sha}`")
    if meta:
        lines.append(" | ".join(meta))
        lines.append("")

    lines.append(
        "_Automated analysis from `pr_dag_analysis.py` — aligned with "
        "`.github/skills/airflow-dag-review` and `.github/pull_request_template.md`. "
        "Updated on each push._"
    )
    lines.append("")

    if not files:
        lines.append("No `DAG/` or `example-dag/` Python files changed in this PR.")
        lines.append("")
        lines.append("**Overall:** SKIPPED")
        OUTPUT.write_text("\n".join(lines) + "\n", encoding="utf-8")
        return 0

    owner_ids = load_owner_dag_ids()
    reports = [analyze_file(f, owner_ids) for f in files]
    checklist = build_checklist_summary(reports)

    blocking = any(r.blocking for r in reports)
    pass_auto = sum(1 for c in checklist if c.status == "PASS")
    fail_auto = sum(1 for c in checklist if c.status == "FAIL")
    warn_auto = sum(1 for c in checklist if c.status == "WARN")

    overall = "BLOCKED" if blocking else "READY (automated checks)"
    lines.extend([
        "### Summary",
        "",
        f"| | |",
        f"|---|---|",
        f"| **Overall** | **{overall}** |",
        f"| Files analyzed | {len(files)} |",
        f"| Checklist (auto) | {pass_auto} PASS, {fail_auto} FAIL, {warn_auto} WARN, "
        f"{sum(1 for c in checklist if c.status == 'MANUAL')} MANUAL |",
        "",
        "### Changed files",
        "",
    ])
    for f in files:
        lines.append(f"- `{f}`")
    lines.append("")

    lines.extend(["### PR checklist (automated signals)", "", "| # | Item | Status | Notes |", "|---|------|--------|-------|"])
    for c in checklist:
        note = c.detail.replace("|", "\\|")[:200] if c.detail else "—"
        lines.append(f"| {c.item_id} | {c.title} | **{status_badge(c.status)}** | {note} |")
    lines.append("")

    lines.append("### Per-file analysis")
    lines.append("")
    for r in reports:
        lines.append(f"#### `{r.path}`")
        if r.dag_ids:
            lines.append(f"- **dag_id:** `{', '.join(r.dag_ids)}`")
        lines.append("")
        lines.append("| Check | Status | Detail |")
        lines.append("|-------|--------|--------|")
        for name, st, det in r.checks:
            det_cell = det.replace("|", "\\|")[:150] if det else "—"
            lines.append(f"| {name} | **{st}** | {det_cell} |")
        lines.append("")

    lines.extend([
        "---",
        "### Next steps",
        "",
    ])
    if blocking:
        lines.append("1. Fix **FAIL** items above and push again.")
        lines.append("2. This check will re-run and update this comment.")
    else:
        lines.append("1. Automated gates passed — complete **MANUAL** checklist items in the PR description.")
        lines.append("2. Optional: run agent `dag-reviewer` in VS Code or Copilot CLI for deeper review.")
    lines.append("")
    lines.append("| Tool | Command |")
    lines.append("|------|---------|")
    lines.append("| Local | `scripts/review-dag.ps1` or `scripts/review-dag.sh` |")
    lines.append("| VS Code | Agent `dag-reviewer` or `/review-dag-pr` |")
    lines.append("")
    lines.append("_Workflow: `dag_standards_validation.yml`_")

    OUTPUT.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return 1 if blocking else 0


if __name__ == "__main__":
    raise SystemExit(main())
