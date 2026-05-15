# Copilot `.github` structure comparison

Comparison of **GitHub’s official** [copilot-cli-for-beginners](https://github.com/github/copilot-cli-for-beginners/tree/main/.github) layout versus **datalake-airflow-jobs** (Invitation Homes / Enterprise Data alignment).

**Last reviewed:** May 2026  
**Official reference:** https://github.com/github/copilot-cli-for-beginners/tree/main/.github

---

## Executive summary

| Question | Answer |
|----------|--------|
| Which layout is “better”? | **Neither alone** — use a **hybrid**. |
| Official beginners repo optimizes for | Teaching Copilot CLI with a **minimal** surface area. |
| Our repo optimizes for | **Enterprise Airflow standards**, PR/CI gates, and IH Confluence guidance. |
| What we should add from GitHub’s repo | **Custom agents** (`.github/agents/`), optional **root** `copilot-instructions.md`. |
| What we should keep from our setup | **`instructions/`** (scoped rules), **`prompts/`** (slash workflows), **rich skills** (`references/`, per-skill `scripts/`). |

---

## Side-by-side directory map

### GitHub `copilot-cli-for-beginners`

```
.github/
├── copilot-instructions.md      # Single always-on project file (repo root of .github)
├── agents/
│   ├── hello-world.agent.md
│   ├── pytest-helper.agent.md
│   └── python-reviewer.agent.md
├── skills/
│   ├── code-checklist/SKILL.md
│   ├── commit-message/SKILL.md
│   ├── hello-world/SKILL.md
│   └── pytest-gen/SKILL.md
├── scripts/                       # Repo maintenance (NOT Copilot skill scripts)
│   ├── create-tapes.js
│   ├── generate-chapter-headers.py
│   └── ...
├── aw/
│   └── actions-lock.json          # Agent workflow lock metadata
├── workflows/
├── dependabot.yml
├── ISSUE_TEMPLATE/
├── uvs.csv / views.csv            # Course-specific data
└── (no prompts/ folder)
└── (no instructions/ folder)
```

### datalake-airflow-jobs (current)

```
.github/
├── instructions/                  # IH / VS Code pattern (multiple files + applyTo)
│   ├── copilot-instructions.md
│   └── airflow-dags.instructions.md   # applyTo: DAG/**/*.py
├── prompts/                       # IH Confluence pattern (slash commands)
│   ├── scaffold-new-dag.prompt.md
│   └── review-dag-pr.prompt.md
├── skills/
│   ├── airflow-dag-scaffold/
│   │   ├── SKILL.md
│   │   ├── references/            # orchestration, PR checklist, patterns
│   │   └── scripts/
│   │       └── validate_dag_structure.py
│   └── airflow-dag-review/
│       └── SKILL.md
├── workflows/                     # CI + MWAA deploy (pre-existing)
│   └── workflow_scripts/          # CI validators (top-level code, etc.)
├── pull_request_template.md
├── CODEOWNERS
├── agents/
│   ├── dag-planner.agent.md
│   ├── dag-implementer.agent.md
│   └── dag-reviewer.agent.md
├── copilot-instructions.md          # Entry point → instructions/
└── (no .github/scripts/ for Copilot — scripts live inside skills)
```

---

## Mechanism comparison

| Mechanism | Purpose | Official beginners | Our repo | IH Confluence (`Supercharging Copilot`, `Agent Skills`) |
|-----------|---------|-------------------|----------|--------------------------------------------------------|
| **Custom instructions** | Always-on project context | One file: `.github/copilot-instructions.md` | Folder: `.github/instructions/*.md` with `applyTo` globs | `.github/instructions/` ✅ |
| **Prompt files** | Reusable `/` workflows in chat | Not used in `.github` | `.github/prompts/*.prompt.md` | `.github/prompts/` ✅ |
| **Agent skills** | On-demand multi-step playbooks | `.github/skills/{name}/SKILL.md` (simple) | Same path + `references/` + `scripts/` | `.github/skills/` ✅ |
| **Custom agents** | Specialist personas + tools | `.github/agents/*.agent.md` | Missing | Documented; not yet added |
| **Repo scripts** | Human/CI automation | `.github/scripts/` (course tooling) | Under `workflows/workflow_scripts/` + inside skills | N/A (different purpose) |
| **Skill scripts** | Agent-run validation | Not in official sample skills | `skills/.../scripts/validate_dag_structure.py` | Recommended in Agent Skills doc ✅ |

---

## Detail: Custom instructions

### Official approach

- **Location:** `.github/copilot-instructions.md` only.
- **Content:** Course context, writing tone, chapter structure, maintenance matrix (when to update skills/agents).
- **Pros:** Simple; obvious entry point; matches many GitHub samples.
- **Cons:** One file grows large; harder to scope rules to `DAG/**` only.

### Our approach

- **Location:** `.github/instructions/copilot-instructions.md` + `airflow-dags.instructions.md`.
- **Scoped file** uses frontmatter, e.g. `applyTo: 'DAG/**/*.py'`, so DAG rules load only when relevant.
- **Pros:** Aligns with IH Enterprise Data docs; saves context window; separates global vs DAG rules.
- **Cons:** Some tools/users expect the single root file name.

### Recommendation

**Keep `instructions/`** and optionally add a **thin** `.github/copilot-instructions.md` that points to the folder or includes the highest-signal bullets (for tools that only read the root file).

---

## Detail: Prompt files

### Official approach

- **No `.github/prompts/`** in the beginners repo.
- Workflows are taught via chapters; agents/skills cover repeatable tasks.
- Prompt files are a **VS Code / Copilot Chat** feature documented in IH materials, not demonstrated in that sample repo.

### Our approach

- **`scaffold-new-dag.prompt.md`** and **`review-dag-pr.prompt.md`** with `mode: agent` and placeholders.
- **Pros:** One-shot slash commands for common ED workflows; good for onboarding.
- **Cons:** Overlap with skills if prompts only say “use skill X” (acceptable — prompts are entry points).

### Recommendation

**Keep `prompts/`** — official repo omission is course simplicity, not a best-practice against prompts. IH explicitly documents `.github/prompts/`.

---

## Detail: Skills

### Official approach

Example: `pytest-gen/SKILL.md`

- Short skill: frontmatter + template + checklist.
- **No** `references/` or per-skill `scripts/` in the sample repo.
- Skills are **generic** (commit message, hello-world, pytest).

### Our approach

Example: `airflow-dag-scaffold/`

- **SKILL.md** = workflow steps + checklist.
- **references/** = orchestration standards, PR checklist, DAG patterns (distilled from `Documents/`).
- **scripts/** = `validate_dag_structure.py` (agent-invokable).

### Recommendation

**Our richer skill layout is better for production data engineering.** Official samples are intentionally minimal for teaching. Follow the **Agent Skills** open standard (references one level deep, scripts inside skill folder). Do not dumb down to match beginners repo only.

| Aspect | Official sample | Ours | Better for Airflow repo |
|--------|-----------------|------|-------------------------|
| Skill depth | ~50 lines | ~100+ lines + refs | Ours |
| Domain refs | In SKILL.md body | `references/*.md` | Ours (progressive disclosure) |
| Validation | External pytest | In-skill Python script | Ours |

---

## Detail: Custom agents

### Official approach

Example: `python-reviewer.agent.md`

```yaml
---
name: python-reviewer
description: Python code quality specialist...
tools: ["read", "edit", "search"]
---
```

- Defines **persona**, expertise, review severity tiers.
- Separate from skills: agent = *who*; skill = *how*.

### Our approach

- **`.github/agents/`** with three agents and handoffs (see below).

| Agent | Role | Tools |
|-------|------|-------|
| `dag-planner` | Research + plan only; no code | read, search |
| `dag-implementer` | Build via `airflow-dag-scaffold` skill | read, edit, search, execute |
| `dag-reviewer` | Pre-PR audit via `airflow-dag-review` skill | read, search, execute |

Handoffs: planner → implementer → reviewer (and back to implementer/planner when needed).

This matches IH **Pattern 2: Staged Development Workflow** (planner → implementer).

---

## Detail: Scripts — two different meanings

| Path | Official beginners | Our repo |
|------|-------------------|----------|
| `.github/scripts/` | Course build: GIFs, chapter headers, demos | **Not used** |
| `.github/workflows/workflow_scripts/` | N/A | **CI**: `analyze_top_level_code.py`, file name lint, etc. |
| `.github/skills/*/scripts/` | N/A | **Copilot**: `validate_dag_structure.py` |

**Do not move CI scripts into `.github/scripts/`** — that would confuse Copilot CLI’s convention (maintenance vs skill tooling). Official `.github/scripts/` is repo-specific to their course, not a Copilot standard.

---

## What official repo has that we lack

| Item | Value for us | Priority |
|------|--------------|----------|
| `.github/agents/*.agent.md` | Staged plan/build/review personas | ✅ Added |
| Root `.github/copilot-instructions.md` | Tool compatibility / discoverability | Medium |
| Maintenance matrix in instructions | “When you change X, update Y” | Medium (add to our `copilot-instructions`) |
| `tools:` on agents | Limit read/edit/search for safer review agent | Medium |

## What we have that official repo lacks

| Item | Value | Keep? |
|------|-------|-------|
| `.github/instructions/` + `applyTo` | Scoped DAG rules | **Yes** |
| `.github/prompts/` | Slash workflows | **Yes** |
| Domain `references/` in skills | MWAA / Snowflake / PR standards | **Yes** |
| Skill validation scripts | Pre-PR DAG checks | **Yes** |
| Existing `workflows/` + PR template | Real CI/MWAA pipeline | **Yes** (unrelated to Copilot sample) |

---

## “Which is better?” by goal

| Goal | Prefer |
|------|--------|
| Learn Copilot CLI quickly | Official beginners layout |
| Enforce ED orchestration + PR checklist | **Our layout** |
| Match IH Confluence docs | **Our layout** (instructions + prompts + skills) |
| Minimal files, small repo | Official (single instructions file, simple skills) |
| Production DAG team with CI | **Hybrid** (below) |

---

## Recommended target layout (hybrid)

```
.github/
├── copilot-instructions.md              # Entry point → instructions/
├── instructions/
│   ├── copilot-instructions.md          # Full project context
│   └── airflow-dags.instructions.md     # KEEP: DAG/** scoped
├── prompts/                             # KEEP
├── agents/                              # dag-planner / implementer / reviewer
├── skills/                              # KEEP: rich structure
│   └── airflow-dag-scaffold/
│       ├── SKILL.md
│       ├── references/
│       └── scripts/
├── workflows/                           # KEEP: CI/MWAA (unchanged)
└── pull_request_template.md             # KEEP
```

**Do not remove** `instructions/` or `prompts/` to match GitHub’s beginners repo — that would **regress** against IH internal documentation.

---

## Alignment matrix (three sources)

| Feature | GitHub beginners | IH Confluence | datalake-airflow-jobs today |
|---------|------------------|---------------|----------------------------|
| `.github/skills/` | ✅ | ✅ | ✅ |
| `.github/instructions/` | ❌ | ✅ | ✅ |
| `.github/prompts/` | ❌ | ✅ | ✅ |
| `.github/agents/` | ✅ | ✅ | ✅ |
| Root `copilot-instructions.md` | ✅ | ✅ (also allows folder) | ✅ |
| Skill `references/` | ❌ (sample) | ✅ | ✅ |
| Skill `scripts/` | ❌ (sample) | ✅ | ✅ |

---

## Action items for this repository

1. ~~**Add** `.github/agents/` — `dag-planner`, `dag-implementer`, `dag-reviewer`.~~ ✅ Done
2. ~~**Optional** — Add `.github/copilot-instructions.md` with 10–20 lines + link to `instructions/`.~~ ✅ Done
3. **Keep** `instructions/`, `prompts/`, and rich `skills/` as-is.
4. **Do not** duplicate CI scripts under `.github/scripts/` unless you add non-Copilot repo automation there.
5. **Document** in PR template or team wiki that live tests use `example-dag/copilot_live_test_workflow.py` + skill validators.

---

## References

- GitHub official: https://github.com/github/copilot-cli-for-beginners/tree/main/.github
- IH internal (repo `Documents/`):
  - `Agent+Skills+in+GitHub+Copilot,+a+game+changer.doc`
  - `Supercharging+Copilot_+Custom+Instructions,+Prompt+Files+and+Custom+Agents.doc`
- VS Code Agent Skills: https://code.visualstudio.com/docs/copilot/customization/agent-skills
- This repo’s Copilot assets: `.github/instructions/`, `.github/prompts/`, `.github/skills/`
