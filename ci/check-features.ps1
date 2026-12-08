$ErrorActionPreference = 'Stop'
Push-Location (Join-Path $PSScriptRoot '..')
try {
    foreach ($features in @('', 'alloc', 'std', 'alloc,std', 'threaded', 'alloc,threaded', 'std,threaded', 'alloc,std,threaded')) {
        $cargoArgs = @('check', '--locked', '--no-default-features')
        if ($features) { $cargoArgs += @('--features', $features) }
        & cargo +stable @cargoArgs
        if ($LASTEXITCODE -ne 0) { throw "Feature check failed for '$features'" }
    }
} finally {
    Pop-Location
}
