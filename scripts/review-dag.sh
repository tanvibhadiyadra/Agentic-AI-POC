#!/usr/bin/env bash
# Pre-PR DAG review helper — runs repo validators and prints Copilot CLI next steps.
# Usage:
#   ./scripts/review-dag.sh DAG/my_workflow.py
#   ./scripts/review-dag.sh --changed

set -euo pipefail
REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$REPO_ROOT"

ANALYSIS=".github/workflows/workflow_scripts/pr_dag_analysis.py"

changed_files() {
  local base
  base="$(git merge-base HEAD origin/main 2>/dev/null || echo "HEAD~1")"
  git diff --name-only --diff-filter=ACMRT "$base" HEAD \
    | grep -E '^(DAG|example-dag)/.*\.py$' || true
}

FILES=()
if [[ "${1:-}" == "--changed" ]]; then
  while IFS= read -r f; do
    [[ -n "$f" ]] && FILES+=("$f")
  done < <(changed_files)
else
  FILES=("$@")
fi

if [[ ${#FILES[@]} -eq 0 ]]; then
  echo "Usage: $0 DAG/<file>.py [...]"
  echo "       $0 --changed"
  exit 1
fi

FAILED=0
echo ""
echo "=== PR DAG analysis (local) ==="
python "$ANALYSIS" "${FILES[@]}" || FAILED=1
if [[ -f dag_pr_analysis_comment.md ]]; then
  cat dag_pr_analysis_comment.md
fi

echo ""
echo "=== Copilot (manual — full checklist) ==="
echo ""
echo "  VS Code:  agent 'dag-reviewer' or /review-dag-pr"
echo "  CLI:      copilot → Use airflow-dag-review skill on: ${FILES[*]}"
echo ""
echo "  Docs:     Documents/Copilot-Automation-Guide.md"
echo ""

if [[ $FAILED -ne 0 ]]; then
  echo "Validators reported issues — fix before opening PR."
  exit 1
fi

echo "Automated checks passed. Run dag-reviewer for full 16-item PR review."
exit 0
