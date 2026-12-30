<#
.SYNOPSIS
    Arrête la stack NoSQL (avec option -PurgeVolumes pour réinitialiser les données).
#>
[CmdletBinding()]
param(
    [switch]$PurgeVolumes
)

$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent $PSScriptRoot
Push-Location $Root
try {
    $argsList = @("compose", "-f", "docker-compose.yml", "-f", "docker-compose.cassandra-cluster.yml", "--profile", "benchmark", "down", "--remove-orphans")
    if ($PurgeVolumes) {
        $argsList += "-v"
        Write-Host "[down.ps1] Arrêt et suppression des volumes de données..." -ForegroundColor Yellow
    } else {
        Write-Host "[down.ps1] Arrêt des conteneurs (volumes conservés)..." -ForegroundColor Cyan
    }
    & docker @argsList
} finally {
    Pop-Location
}
