param([string] $MetadataPath)

$ErrorActionPreference = 'Stop'
Push-Location (Join-Path $PSScriptRoot '..')
try {
    if ($MetadataPath) {
        $json = Get-Content -Raw -LiteralPath $MetadataPath
    } else {
        $json = & cargo +stable metadata --format-version 1 --all-features --offline --locked
        if ($LASTEXITCODE -ne 0) { throw 'cargo metadata failed' }
    }
    $metadata = ConvertFrom-Json -InputObject ($json -join "`n")
    if ($metadata.packages.Count -ne 1 -or $metadata.packages[0].name -ne 'dezhban' -or
        $metadata.packages[0].dependencies.Count -ne 0 -or $metadata.resolve.nodes.Count -ne 1) {
        throw 'dezhban requires exactly one package and zero dependencies'
    }
    $lock = Get-Content -Raw -LiteralPath 'Cargo.lock'
    if ([regex]::Matches($lock, '(?m)^\[\[package\]\]').Count -ne 1 -or
        $lock -notmatch '(?m)^name = "dezhban"$') {
        throw 'Cargo.lock contains an unexpected package'
    }
    Write-Output 'Verified one local package and zero dependencies.'
} finally {
    Pop-Location
}
