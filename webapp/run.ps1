<#
.SYNOPSIS
    Démarre la Console Web Anti-Fraude & Supervision NoSQL sur http://localhost:8000
#>
[CmdletBinding()]
param(
    [int]$Port = 8000,
    [string]$BindHost = "127.0.0.1"
)

$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent $PSScriptRoot
Push-Location $Root
try {
    $py = Join-Path $Root ".venv\Scripts\python.exe"
    if (-not (Test-Path $py)) {
        throw ".venv introuvable. Créez d'abord l'environnement virtuel Python."
    }
    Write-Host "[webapp] Lancement sur http://${BindHost}:${Port}" -ForegroundColor Cyan
    & $py -m uvicorn webapp.app:app --host $BindHost --port $Port
} finally {
    Pop-Location
}
