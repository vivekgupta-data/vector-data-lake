$ErrorActionPreference = "Stop"
Write-Host "=== Unified Vector Data Lake -- Full Verification (Phase 0 + 1 + 2) ===" -ForegroundColor Cyan

if (Get-Command ruff -ErrorAction SilentlyContinue) {
    Write-Host "[1/3] Running ruff lint..." -ForegroundColor Yellow
    ruff check packages lakehouse orchestration services tests
} else {
    Write-Host "[1/3] ruff not installed (skipping optional lint)" -ForegroundColor DarkGray
}

if (Get-Command mypy -ErrorAction SilentlyContinue) {
    Write-Host "[2/3] Running mypy type check..." -ForegroundColor Yellow
    mypy packages/core
} else {
    Write-Host "[2/3] mypy not installed (skipping optional type check)" -ForegroundColor DarkGray
}

Write-Host "[3/3] Running unit, contract and integration tests..." -ForegroundColor Yellow
python -m unittest discover -s tests -p "test_*.py" -v
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

Write-Host "`nAll Phase 0, 1, and 2 tests passed!" -ForegroundColor Green
