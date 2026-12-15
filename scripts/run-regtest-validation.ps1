# Pre-mainnet regtest validation orchestrator
# Builds with .NET 11, runs share -> submitblock -> on-chain checks.
$ErrorActionPreference = "Stop"

$Root = Split-Path -Parent (Split-Path -Parent $MyInvocation.MyCommand.Path)
Set-Location $Root
$Dotnet = (Get-Command dotnet -CommandType Application -ErrorAction Stop | Select-Object -First 1).Source

function Invoke-Dotnet {
    # Windows PowerShell turns redirected native stderr (including expected
    # gateway ALERT logs) into error records. Use the process exit code.
    $ErrorActionPreference = "Continue"
    $global:LASTEXITCODE = $null
    & $Dotnet @args
    if ($null -eq $LASTEXITCODE) { exit 1 }
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
}

Write-Host "==> Building MiningcoreBtcSolo (.NET 11 Release)"
Invoke-Dotnet publish src/MiningcoreBtcSolo/MiningcoreBtcSolo.csproj -c Release -o build --framework net11.0

Write-Host "==> Building regtest harness"
Invoke-Dotnet build src/MiningcoreBtcSolo.Regtest/MiningcoreBtcSolo.Regtest.csproj -c Release

$gatewayName = if ([IO.Path]::DirectorySeparatorChar -eq '\') { "MiningcoreBtcSolo.exe" } else { "MiningcoreBtcSolo" }
$gatewayPath = Join-Path (Join-Path $Root "build") $gatewayName
if (-not (Test-Path -LiteralPath $gatewayPath -PathType Leaf)) {
    throw "Published gateway executable not found: $gatewayPath"
}
$publishedHash = (Get-FileHash -LiteralPath (Join-Path $Root "build/MiningcoreBtcSolo.dll") -Algorithm SHA256).Hash
$referencedHash = (Get-FileHash -LiteralPath (Join-Path $Root "src/MiningcoreBtcSolo.Regtest/bin/Release/net11.0/MiningcoreBtcSolo.dll") -Algorithm SHA256).Hash
if ($publishedHash -ne $referencedHash) {
    throw "Published gateway DLL differs from the library referenced by the regression harness."
}
Write-Host "==> Published gateway: $gatewayPath"
Write-Host "==> Production DLL SHA256: $publishedHash"

$mode = if ($args.Count -gt 0) { $args[0] } else { "all" }
$extraArgs = if ($args.Count -gt 1) { $args[1..($args.Count - 1)] } else { @() }

$previousGatewayPath = $env:MININGCORE_GATEWAY_PATH
try {
    $env:MININGCORE_GATEWAY_PATH = $gatewayPath
    if ($mode -eq "suite") {
        $suiteModes = @(
            "vardiff", "encoding", "p2p-admin", "shutdown", "safety", "synthetic-gbt",
            "all", "p2p-fast", "lifecycle", "core-restart", "extranonce", "large-mempool"
        )
        foreach ($suiteMode in $suiteModes) {
            Write-Host "==> Running regtest validation mode=$suiteMode"
            Invoke-Dotnet run --project src/MiningcoreBtcSolo.Regtest/MiningcoreBtcSolo.Regtest.csproj -c Release --no-build -- $suiteMode @extraArgs
        }
        Write-Host "ALL 12 NON-REDUNDANT REGTEST MODES PASSED"
        exit 0
    }

    Write-Host "==> Running regtest validation mode=$mode"
    Invoke-Dotnet run --project src/MiningcoreBtcSolo.Regtest/MiningcoreBtcSolo.Regtest.csproj -c Release --no-build -- $mode @extraArgs
    exit $LASTEXITCODE
}
finally {
    $env:MININGCORE_GATEWAY_PATH = $previousGatewayPath
}
