<#
.SYNOPSIS
    Démarre de façon idempotente la stack NoSQL de détection de fraude.
.PARAMETER Mode
    default  : Redpanda + Mongo RS 3 nœuds + Cassandra 1 nœud + Redis + Neo4j
    bench    : default + PostgreSQL 17 (témoin benchmarks)
    cluster  : remplace Cassandra 1 nœud par un cluster Cassandra 3 nœuds (RF=3)
    minimal  : profil réduit pour machine 8 Go de RAM
.PARAMETER IncludeBenchmark
    Ajoute PostgreSQL 17 même en mode cluster ou minimal.
#>
[CmdletBinding()]
param(
    [ValidateSet("default", "bench", "cluster", "minimal")]
    [string]$Mode = "default",
    [switch]$IncludeBenchmark
)

$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent $PSScriptRoot
Push-Location $Root
try {
    if (-not (Test-Path ".env")) {
        Copy-Item ".env.example" ".env"
        Write-Host "[up.ps1] .env créé depuis .env.example" -ForegroundColor Cyan
    }

    docker info > $null 2>&1
    if ($LASTEXITCODE -ne 0) {
        throw "Le daemon Docker n'est pas joignable. Lancez Docker Desktop puis réessayez."
    }

    $composeArgs = @("compose", "-f", "docker-compose.yml")

    if ($Mode -eq "cluster") {
        Write-Host "[up.ps1] Transition propre vers Cassandra 3 nœuds (arrêt éventuel du nœud unique)..." -ForegroundColor Yellow
        docker compose -f docker-compose.yml stop cassandra cassandra-init 2>$null | Out-Null
        docker compose -f docker-compose.yml rm -f cassandra 2>$null | Out-Null
        $composeArgs += @("-f", "docker-compose.cassandra-cluster.yml")
    } elseif ($Mode -eq "minimal") {
        Write-Host "[up.ps1] Profil minimal (8 Go RAM)..." -ForegroundColor Yellow
        $composeArgs += @("-f", "docker-compose.minimal.yml")
    } else {
        # Si on repasse du cluster 3 nœuds au mode 1 nœud, libérer le port 9042
        $c1 = docker ps -a --format "{{.Names}}" | Where-Object { $_ -eq "fraud-cassandra-1" }
        if ($c1) {
            Write-Host "[up.ps1] Transition propre vers Cassandra 1 nœud (arrêt du cluster 3 nœuds)..." -ForegroundColor Yellow
            docker compose -f docker-compose.yml -f docker-compose.cassandra-cluster.yml stop cassandra-1 cassandra-2 cassandra-3 cassandra-init 2>$null | Out-Null
            docker compose -f docker-compose.yml -f docker-compose.cassandra-cluster.yml rm -f cassandra-1 cassandra-2 cassandra-3 2>$null | Out-Null
        }
    }

    if ($Mode -eq "bench" -or $IncludeBenchmark) {
        $composeArgs += @("--profile", "benchmark")
    }

    $composeArgs += @("up", "-d", "--remove-orphans")
    Write-Host "[up.ps1] Exécution : docker $($composeArgs -join ' ')" -ForegroundColor Green
    & docker @composeArgs
    if ($LASTEXITCODE -ne 0) {
        throw "Échec de docker compose up (code $LASTEXITCODE)."
    }

    Write-Host "[up.ps1] Attente de convergence des conteneurs et des init-jobs..." -ForegroundColor Cyan
    $initContainers = @("fraud-redpanda-init", "fraud-mongo-init", "fraud-cassandra-init", "fraud-neo4j-init")
    $deadline = (Get-Date).AddMinutes(5)
    while ((Get-Date) -lt $deadline) {
        $pending = @()
        foreach ($name in $initContainers) {
            $st = docker inspect -f "{{.State.Status}}:{{.State.ExitCode}}" $name 2>$null
            if (-not $st) { $pending += "$name(absent)"; continue }
            if ($st -eq "exited:0") { continue }
            if ($st -like "exited:*" -and $st -ne "exited:0") {
                Write-Host "[up.ps1] Logs de $name :" -ForegroundColor Red
                docker logs --tail 40 $name
                throw "Le job d'initialisation $name a échoué ($st)."
            }
            $pending += "$name($st)"
        }
        if ($pending.Count -eq 0) {
            Write-Host "[up.ps1] Tous les jobs d'initialisation ont réussi !" -ForegroundColor Green
            break
        }
        Write-Host "  En cours : $($pending -join ', ')"
        Start-Sleep -Seconds 5
    }

    if ((Get-Date) -ge $deadline) {
        throw "Timeout d'attente des init-jobs (5 min)."
    }

    docker compose -f docker-compose.yml -f docker-compose.cassandra-cluster.yml --profile benchmark ps -a
} finally {
    Pop-Location
}
