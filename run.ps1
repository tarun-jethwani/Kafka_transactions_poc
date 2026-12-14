<#
.SYNOPSIS
    Bring the Kafka + Spark hop-classifier POC up (or down) via docker compose.

.DESCRIPTION
    Convenience wrapper around the Phase 2 docker-compose stack:
        kafka, kafka-ui, kafka-init,
        seed-init,
        producer, consumer,
        spark-master, spark-worker, spark-app (hop_enricher.py)

    - Verifies the Docker daemon is up; if not, attempts to launch Docker
      Desktop and waits for it (up to 3 minutes by default).
    - Runs the chosen docker compose action and prints useful follow-ups.

.PARAMETER Action
    up        (default) Bring the stack up detached, then show status.
    down      Stop containers, keep volumes and ./data / ./checkpoints.
    nuke      down -v AND delete local ./data and ./checkpoints (full reset).
    status    Show `docker compose ps` + Kafka topics + the service URLs.
    logs      Tail logs; combine with -Service to narrow to one service.
    rebuild   docker compose build --no-cache, then up -d. Use after you
              change producer.py / consumer.py / hop_enricher.py / Dockerfiles.

.PARAMETER Service
    Only meaningful with -Action logs. Service name from docker-compose.yml
    (e.g. producer, consumer, spark-app, kafka, seed-init).

.PARAMETER DockerStartTimeoutSeconds
    How long to wait for Docker Desktop to become responsive. Default 180.

.EXAMPLE
    # Start everything (most common)
    .\run.ps1

.EXAMPLE
    # Watch enriched events as the consumer prints them
    .\run.ps1 -Action logs -Service consumer

.EXAMPLE
    # Watch Spark job progress (JobProgress / batch completion lines)
    .\run.ps1 -Action logs -Service spark-app

.EXAMPLE
    # Stop everything but keep seeded data + Kafka messages for next run
    .\run.ps1 -Action down

.EXAMPLE
    # Full reset: wipe Kafka data, seeded accounts, and Spark checkpoints
    .\run.ps1 -Action nuke

.EXAMPLE
    # After editing producer.py or hop_enricher.py
    .\run.ps1 -Action rebuild
#>

[CmdletBinding()]
param(
    [ValidateSet("up", "down", "nuke", "status", "logs", "rebuild")]
    [string]$Action = "up",

    [string]$Service = "",

    [int]$DockerStartTimeoutSeconds = 180
)

$ErrorActionPreference = "Stop"

# Always run relative to this script's folder so paths like ./data work
# regardless of where the user invoked it from.
$ProjectRoot = Split-Path -Parent $PSCommandPath
Set-Location $ProjectRoot

function Write-Step([string]$msg) {
    Write-Host ""
    Write-Host "==> $msg" -ForegroundColor Cyan
}

function Test-DockerDaemon {
    # Returns $true if `docker info` succeeds, $false otherwise. Quiet.
    & docker info --format "{{.ServerVersion}}" *> $null
    return ($LASTEXITCODE -eq 0)
}

function Start-DockerDesktop {
    $candidates = @(
        "$env:ProgramFiles\Docker\Docker\Docker Desktop.exe",
        "$env:LOCALAPPDATA\Docker\Docker Desktop.exe"
    )
    $exe = $candidates | Where-Object { Test-Path $_ } | Select-Object -First 1
    if (-not $exe) {
        Write-Host "Docker Desktop.exe not found in the usual locations:" -ForegroundColor Yellow
        $candidates | ForEach-Object { Write-Host "  - $_" }
        Write-Host "Please start Docker Desktop manually and re-run this script." -ForegroundColor Yellow
        exit 1
    }
    Write-Step "Launching Docker Desktop: $exe"
    Start-Process -FilePath $exe | Out-Null
}

function Wait-ForDocker([int]$TimeoutSeconds) {
    Write-Step "Waiting for Docker daemon (up to ${TimeoutSeconds}s)..."
    $deadline = (Get-Date).AddSeconds($TimeoutSeconds)
    while ((Get-Date) -lt $deadline) {
        if (Test-DockerDaemon) {
            Write-Host ""
            Write-Host "Docker daemon is up." -ForegroundColor Green
            return
        }
        Start-Sleep -Seconds 3
        Write-Host "." -NoNewline
    }
    Write-Host ""
    Write-Host "Docker daemon did not become ready within ${TimeoutSeconds}s." -ForegroundColor Red
    Write-Host "Open Docker Desktop manually, wait for the whale icon to stop animating, then re-run." -ForegroundColor Red
    exit 1
}

function Ensure-Docker {
    if (Test-DockerDaemon) {
        Write-Step "Docker daemon already running."
        return
    }
    Start-DockerDesktop
    Wait-ForDocker -TimeoutSeconds $DockerStartTimeoutSeconds
}

function Show-Status {
    Write-Step "docker compose ps"
    docker compose ps

    Write-Step "Kafka topics"
    # kafka exec can fail transiently right after compose up while kafka is
    # still mid-healthcheck; swallow the error so `status` never explodes.
    docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh `
        --bootstrap-server kafka:19092 --list 2>$null
    if ($LASTEXITCODE -ne 0) {
        Write-Host "  (kafka not yet reachable - give it ~20s and re-run -Action status)" -ForegroundColor DarkGray
    }

    Write-Step "URLs"
    Write-Host "  Kafka UI:         http://localhost:8080"
    Write-Host "  Spark master UI:  http://localhost:8081"
    Write-Host "  Spark app UI:     http://localhost:4040   (only once spark-app registers a streaming query)"
}

switch ($Action) {

    "up" {
        Ensure-Docker
        Write-Step "docker compose up -d --build"
        # --build so that first-run or source edits produce fresh images for
        # the services whose code lives in this repo (seed/producer/consumer).
        docker compose up -d --build
        if ($LASTEXITCODE -ne 0) {
            Write-Host "docker compose up failed." -ForegroundColor Red
            exit $LASTEXITCODE
        }
        Start-Sleep -Seconds 4
        Show-Status
        Write-Host ""
        Write-Host "Next:" -ForegroundColor Cyan
        Write-Host "  Watch enriched events:  .\run.ps1 -Action logs -Service consumer"
        Write-Host "  Watch Spark job:        .\run.ps1 -Action logs -Service spark-app"
        Write-Host "  Stop everything:        .\run.ps1 -Action down"
        Write-Host "  Full wipe:              .\run.ps1 -Action nuke"
    }

    "rebuild" {
        Ensure-Docker
        Write-Step "docker compose build --no-cache"
        docker compose build --no-cache
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
        Write-Step "docker compose up -d"
        docker compose up -d
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
        Start-Sleep -Seconds 4
        Show-Status
    }

    "down" {
        Ensure-Docker
        Write-Step "docker compose down"
        docker compose down
    }

    "nuke" {
        Ensure-Docker
        Write-Step "docker compose down -v   (deletes kafka-data volume)"
        docker compose down -v
        foreach ($d in @("data", "checkpoints")) {
            if (Test-Path ".\$d") {
                Write-Step "Removing .\$d"
                Remove-Item -Recurse -Force ".\$d"
            }
        }
        Write-Host ""
        Write-Host "Nuke complete. Next 'up' will re-seed accounts from scratch." -ForegroundColor Green
    }

    "status" {
        Ensure-Docker
        Show-Status
    }

    "logs" {
        Ensure-Docker
        if ($Service) {
            Write-Step "docker compose logs -f --tail=200 $Service   (Ctrl+C to stop)"
            docker compose logs -f --tail=200 $Service
        } else {
            Write-Step "docker compose logs -f --tail=100   (Ctrl+C to stop)"
            docker compose logs -f --tail=100
        }
    }
}
