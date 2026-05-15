# Pre-PR DAG review helper — runs repo validators and prints Copilot CLI next steps.
# Usage:
#   .\scripts\review-dag.ps1 DAG\my_workflow.py
#   .\scripts\review-dag.ps1 -AllChanged

param(
    [Parameter(Position = 0)]
    [string[]]$Paths = @(),

    [switch]$AllChanged
)

$ErrorActionPreference = "Stop"
$RepoRoot = Split-Path -Parent $PSScriptRoot
Set-Location $RepoRoot

$Analysis = ".github\workflows\workflow_scripts\pr_dag_analysis.py"

function Get-ChangedDagFiles {
    $base = git merge-base HEAD origin/main 2>$null
    if (-not $base) { $base = "HEAD~1" }
    git diff --name-only --diff-filter=ACMRT $base HEAD |
        Where-Object { $_ -match '^(DAG|example-dag)/.*\.py$' }
}

if ($AllChanged) {
    $Paths = @(Get-ChangedDagFiles)
}

if ($Paths.Count -eq 0) {
    Write-Host "Usage: .\scripts\review-dag.ps1 DAG\<file>.py"
    Write-Host "       .\scripts\review-dag.ps1 -AllChanged"
    exit 1
}

Write-Host "`n=== PR DAG analysis (local) ===" -ForegroundColor Cyan
python $Analysis @Paths
$failed = $LASTEXITCODE -ne 0
if (Test-Path "dag_pr_analysis_comment.md") {
    Get-Content "dag_pr_analysis_comment.md"
}

Write-Host "`n=== Copilot (manual - full checklist) ===" -ForegroundColor Cyan
Write-Host @"

  VS Code:  Select agent 'dag-reviewer' or run prompt /review-dag-pr
  CLI:      copilot
            Then: Use airflow-dag-review skill on: $($Paths -join ', ')

  Docs:     Documents/Copilot-Automation-Guide.md

"@

if ($failed) {
    Write-Host "Validators reported issues - fix before opening PR." -ForegroundColor Red
    exit 1
}

Write-Host "Automated checks passed. Run dag-reviewer for full 16-item PR review." -ForegroundColor Green
exit 0
