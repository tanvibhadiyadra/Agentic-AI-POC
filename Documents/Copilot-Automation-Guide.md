# Copilot automation guide — datalake-airflow-jobs

How to automate DAG quality using the assets under `.github/` (instructions, skills, agents, prompts) plus GitHub Actions and local CLI scripts.

**Related:** [Copilot-GitHub-Structure-Comparison.md](Copilot-GitHub-Structure-Comparison.md)

---

## What automates vs what stays manual

| Layer | Runs automatically on PR? | What it does |
|-------|---------------------------|--------------|
| **GitHub Action** `dag_standards_validation.yml` | ✅ Yes (when `DAG/` or `example-dag/` changes) | Structural + top-level validators; **sticky PR comment**; fails check if rules fail |
| **Existing CI** (pylint, top-level-only workflow, Jira, audit/email lint, MWAA sync) | ✅ Yes | Lint, deploy gates (unchanged) |
| **Skills / agents** (`dag-reviewer`, `airflow-dag-scaffold`) | ❌ No | Full checklist + design review when **you** invoke Copilot |
| **GitHub Copilot code review** (product) | ⚙️ Org-dependent | GitHub-hosted AI review on PRs if IH enables it |

**Agents do not run by themselves on every PR.** Automation = **scripts + Actions**; Copilot assets = **how humans (or optional org features) do deeper review**.

---

## Automation tiers (recommended path)

### Tier 1 — Implemented: PR analysis + sticky comment ✅

**Workflow:** `.github/workflows/dag_standards_validation.yml` (job name: **PR DAG Analysis**)

On each PR that touches `DAG/**` or `example-dag/**`:

1. Lists changed `.py` files  
2. Runs **`pr_dag_analysis.py`** — per-file checks + 16-item checklist signals  
3. Posts/updates a **sticky PR comment** (header: `pr-dag-analysis`) with full markdown report  
4. **Fails the check** if any blocking **FAIL** is detected  

Comment includes: PR metadata, summary (BLOCKED / READY), checklist table, per-file analysis, next steps.

### Tier 2 — Implemented: local pre-PR script ✅

Before you push:

```powershell
# Windows
.\scripts\review-dag.ps1 DAG\my_new_workflow.py
.\scripts\review-dag.ps1 -AllChanged
```

```bash
# Linux / macOS / Git Bash
chmod +x scripts/review-dag.sh
./scripts/review-dag.sh DAG/my_new_workflow.py
./scripts/review-dag.sh --changed
```

Same validators as CI, then prints how to run **dag-reviewer** in VS Code or Copilot CLI.

### Tier 3 — Developer habit: Copilot CLI / VS Code

| Step | Tool |
|------|------|
| Plan | Agent `dag-planner` |
| Build | Agent `dag-implementer` + skill `airflow-dag-scaffold` |
| Deep review | Agent `dag-reviewer` + skill `airflow-dag-review` |
| Shortcuts | `/scaffold-new-dag`, `/review-dag-pr` prompts |

**CLI example:**

```bash
cd datalake-airflow-jobs-main
copilot
```

```
Use the airflow-dag-review skill. Review DAG/my_workflow.py against our PR checklist.
```

### Tier 4 — Org-level: GitHub Copilot code review

Ask Enterprise Data / GitHub admins whether **Copilot code review** is enabled for `invitation-homes` org repos. If yes, it can comment on PRs using repository context (including instructions in `.github/`).

This is a **license/settings** feature, not something defined in this repo alone.

### Tier 5 — Advanced: Copilot CLI inside GitHub Actions (optional)

Possible pattern (requires org approval, Copilot CLI in runner, secrets, cost controls):

```yaml
# Illustrative only — not enabled in this repo
- run: |
    copilot -p "Use airflow-dag-review on the changed DAG files in this PR"
```

**Pros:** Closer to “agent review on every PR”.  
**Cons:** Token cost, latency, permissions, nondeterminism, security review.

**Recommendation:** Stay on Tier 1 + Tier 2 + Tier 3 unless leadership approves Tier 4/5.

---

## End-to-end workflow (efficient team process)

```mermaid
flowchart TD
  A[Requirement / Jira] --> B[dag-planner in Copilot]
  B --> C[dag-implementer scaffolds DAG]
  C --> D[scripts/review-dag locally]
  D --> E{Pass?}
  E -->|No| C
  E -->|Yes| F[dag-reviewer optional deep review]
  F --> G[Open PR]
  G --> H[GitHub Actions: DAG standards + pylint + ...]
  H --> I[Sticky PR comment + pass/fail]
  I --> J[Human CODEOWNERS review]
```

---

## PR comments you will see

| Comment source | When |
|----------------|------|
| **PR DAG analysis report** (sticky) | `dag_standards_validation.yml` — full checklist + per-file analysis |
| **Top-level code** (legacy) | `top_level_code_validation.yml` — may still post on added `DAG/` files |
| **Human / Copilot code review** | Manual or org Copilot code review |

If two workflows both comment on top-level code, consider consolidating later; for now both may run on overlapping files.

---

## Mapping assets → automation

| Asset | Automated in CI? | How to use efficiently |
|-------|------------------|-------------------------|
| `validate_dag_structure.py` | ✅ Tier 1 | Called by Action + `review-dag` scripts |
| `airflow-dag-scaffold` skill | ❌ | Implementer agent / CLI before PR |
| `airflow-dag-review` skill | ❌ | Reviewer agent / CLI before or after PR |
| `dag-planner` agent | ❌ | Start of initiative |
| `dag-implementer` agent | ❌ | After plan approved |
| `dag-reviewer` agent | ❌ | Pre-PR or respond to failed CI comment |
| `instructions/` | ❌ (context only) | Loaded by Copilot in IDE/CLI |
| `prompts/` | ❌ | Slash commands in VS Code |

---

## Ideas to extend later

1. **Merge duplicate PR comments** — Single workflow combining top-level + structural checks (one sticky comment).  
2. **PR template bot** — Action reminds author if checklist unchecked (no AI).  
3. **Required check** — Branch protection: require `DAG Standards Validation` to pass.  
4. **Scheduled smoke test** — Run validators on `example-dag/copilot_live_test_workflow.py` nightly.  
5. **Copilot CLI in `workflow_dispatch`** — Manual “Request AI review” button on PR (Tier 5).  
6. **Export review to Jira** — Paste `dag-reviewer` output into ticket comment (process, not code).

---

## Quick reference

| Task | Command / location |
|------|---------------------|
| Local validators | `.\scripts\review-dag.ps1 -AllChanged` |
| CI workflow | `.github/workflows/dag_standards_validation.yml` |
| PR comment generator | `.github/workflows/workflow_scripts/generate_dag_standards_comment.py` |
| Plan DAG | Agent `dag-planner` |
| Build DAG | Agent `dag-implementer` |
| Review DAG | Agent `dag-reviewer` |

---

## FAQ

**Will every PR get an AI review comment?**  
No — only **validator results** unless you run Copilot manually or enable org Copilot code review.

**Does failed DAG standards block merge?**  
Yes, if branch protection requires the **DAG Standards Validation** check (ask admins to add it).

**Is Copilot CLI required for contributors?**  
No — Tier 1 CI is enough for baseline gates; CLI/VS Code improves quality before push.
