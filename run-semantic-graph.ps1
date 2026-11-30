param(
    [string]$Database = "data/wallet-index/canary.sqlite3",
    [double]$Threshold = 10000
)

$ErrorActionPreference = "Stop"
$pythonPath = Join-Path $PSScriptRoot ".runtime/python312/python.exe"
if (-not (Test-Path -LiteralPath $pythonPath)) {
    $pythonPath = Join-Path $PSScriptRoot ".venv/Scripts/python.exe"
}
if (-not (Test-Path -LiteralPath $pythonPath)) {
    throw "No usable Python runtime found"
}

Push-Location $PSScriptRoot
try {
    & $pythonPath -m rika_pipeline.wallets.cli --database $Database `
        graph-ingest --threshold $Threshold
    if ($LASTEXITCODE -ne 0) { throw "semantic market ingestion failed" }

    & $pythonPath -m rika_pipeline.wallets.cli --database $Database `
        graph-candidates --minimum-similarity 0.30 --top-k 12
    if ($LASTEXITCODE -ne 0) { throw "semantic candidate generation failed" }

    & $pythonPath -m rika_pipeline.wallets.cli --database $Database graph-report
    if ($LASTEXITCODE -ne 0) { throw "semantic graph report failed" }
}
finally {
    Pop-Location
}
