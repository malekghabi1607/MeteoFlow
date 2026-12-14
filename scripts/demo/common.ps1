# Fonctions communes aux scripts de démonstration MeteoFlow (D-68 à D-73).
# Chargé par les autres scripts ; ne s'exécute pas seul.
Set-StrictMode -Version 2
# Les commandes Docker écrivent leur progression sur stderr : seul le code de sortie fait foi.
$ErrorActionPreference = 'Continue'
# Sorties Docker et Python en UTF-8 (sinon PowerShell 5.1 les décode en page de code OEM).
try { [Console]::OutputEncoding = New-Object System.Text.UTF8Encoding $false } catch { }
$OutputEncoding = New-Object System.Text.UTF8Encoding $false

$Root = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
$DemoProject = 'meteoflow-demo'
$MainProject = 'meteoflow'
$ComposeFiles = @('-f', (Join-Path $Root 'docker-compose.yml'), '-f', (Join-Path $Root 'docker-compose.demo.yml'))
$RequiredImages = @('meteoflow-python', 'postgres:16-alpine', 'apache/kafka:3.9.0', 'redis:7.4-alpine')
$ProjectLabel = 'com.docker.compose.project'

function Write-Step([string]$Message) { Write-Host "==> $Message" -ForegroundColor Cyan }
function Write-Ok([string]$Message) { Write-Host "    [OK]    $Message" -ForegroundColor Green }
function Write-Warn([string]$Message) { Write-Host "    [ATTENTION] $Message" -ForegroundColor Yellow }
function Exit-Demo([string]$Message, [int]$Code = 1) {
    Write-Host "ERREUR : $Message" -ForegroundColor Red
    exit $Code
}

function Assert-DemoProject {
    # Garde-fou : aucun script de démonstration n'agit sur le projet principal.
    if ($DemoProject -ne 'meteoflow-demo' -or $DemoProject -eq $MainProject) {
        Exit-Demo "projet Docker inattendu ($DemoProject) : opération refusée."
    }
}

function Set-DemoPort([int]$Port) {
    if ($Port -lt 1024 -or $Port -gt 65535) { Exit-Demo "port $Port invalide (1024 à 65535)." }
    # Prioritaire sur DASHBOARD_PORT du fichier .env pour l'interpolation Compose.
    $env:DASHBOARD_PORT = "$Port"
}

function Invoke-DemoCompose {
    # Exécute docker compose sur le seul projet meteoflow-demo ; renvoie le code de sortie.
    Assert-DemoProject
    & docker compose --project-directory $Root -p $DemoProject @ComposeFiles @args | Out-Host
    return $LASTEXITCODE
}

function Assert-Docker {
    $server = (& docker version --format '{{.Server.Version}}' 2>$null)
    if ($LASTEXITCODE -ne 0 -or -not $server) { Exit-Demo 'Docker ne répond pas : démarrer Docker Desktop.' }
    $compose = (& docker compose version --short 2>$null)
    if ($LASTEXITCODE -ne 0 -or -not $compose) { Exit-Demo 'Docker Compose est indisponible.' }
    Write-Ok "Docker $server, Docker Compose $compose"
}

function Assert-EnvFile {
    $path = Join-Path $Root '.env'
    if (-not (Test-Path $path)) { Exit-Demo 'fichier .env absent : copier .env.example vers .env et définir POSTGRES_PASSWORD.' }
    # Contrôle de présence uniquement : la valeur n'est jamais affichée.
    $line = Select-String -Path $path -Pattern '^\s*POSTGRES_PASSWORD\s*=\s*\S' -Quiet
    if (-not $line) { Exit-Demo 'POSTGRES_PASSWORD est vide dans .env.' }
    Write-Ok 'fichier .env présent, mot de passe PostgreSQL défini (valeur non affichée)'
}

function Get-MissingImages {
    $missing = @()
    foreach ($image in $RequiredImages) {
        # Nom exact (tag latest implicite) : un autre tag du même dépôt ne compte pas.
        & docker image inspect --format '{{.Id}}' $image 2>$null | Out-Null
        if ($LASTEXITCODE -ne 0) { $missing += $image }
    }
    return ,$missing
}

function Test-Manifest([string]$ReplayDir) {
    # Vérifie les empreintes SHA-256 et les volumes annoncés par le manifeste versionné.
    $manifestPath = Join-Path $ReplayDir 'manifest.json'
    if (-not (Test-Path $manifestPath)) { return "manifeste absent : $manifestPath" }
    try { $manifest = Get-Content -Raw -Encoding UTF8 $manifestPath | ConvertFrom-Json }
    catch { return 'manifeste illisible (JSON invalide).' }
    $entries = @($manifest.sha256.PSObject.Properties)
    if ($entries.Count -eq 0) { return 'manifeste sans empreinte SHA-256.' }
    foreach ($entry in $entries) {
        $file = Join-Path $ReplayDir $entry.Name
        if (-not (Test-Path $file)) { return "fichier absent : $($entry.Name)" }
        $hash = (Get-FileHash -Algorithm SHA256 -Path $file).Hash.ToLowerInvariant()
        if ($hash -ne $entry.Value) { return "empreinte SHA-256 différente pour $($entry.Name)" }
    }
    $replayFile = Join-Path $ReplayDir 'measurements.jsonl'
    $lines = @(Get-Content -Encoding UTF8 $replayFile | Where-Object { $_.Trim() }).Count
    if ($lines -ne $manifest.replay_measurements) { return "rejeu : $lines lignes, $($manifest.replay_measurements) annoncées" }
    if ($manifest.initial_measurements + $manifest.replay_measurements -ne $manifest.total_measurements) {
        return 'totaux du manifeste incohérents.'
    }
    Write-Ok ("manifeste conforme : {0} fichiers, {1} mesures initiales + {2} rejouées = {3}" -f `
        $entries.Count, $manifest.initial_measurements, $manifest.replay_measurements, $manifest.total_measurements)
    return $null
}

function Test-PortFree([int]$Port) {
    $listeners = @()
    try { $listeners = @(Get-NetTCPConnection -State Listen -LocalPort $Port -ErrorAction Stop) } catch { }
    if ($listeners.Count -gt 0) { return $false }
    $listener = New-Object System.Net.Sockets.TcpListener([System.Net.IPAddress]::Loopback, $Port)
    try { $listener.Start(); return $true } catch { return $false } finally { try { $listener.Stop() } catch { } }
}

function Get-DemoContainerState([string]$Service) {
    $name = "$DemoProject-$Service-1"
    $state = (& docker inspect -f '{{.State.Status}} {{.State.ExitCode}} {{if .State.Health}}{{.State.Health.Status}}{{end}}' $name 2>$null)
    if ($LASTEXITCODE -ne 0) { return $null }
    $parts = "$state".Trim() -split ' '
    $health = ''
    if ($parts.Count -gt 2) { $health = $parts[2] }
    return [pscustomobject]@{ Status = $parts[0]; ExitCode = [int]$parts[1]; Health = $health }
}

function Get-DemoResources {
    # Ressources portant le label du projet meteoflow-demo et le préfixe de nom du projet, et seulement elles.
    # Pour les conteneurs, le label container-number, posé par Compose à la création, écarte un conteneur
    # lancé à la main qui hériterait du label de projet d'une image.
    $filter = "label=$ProjectLabel=$DemoProject"
    return [pscustomobject]@{
        Containers = @(& docker ps -a --filter $filter --filter 'label=com.docker.compose.container-number' `
                --format '{{.Names}}' | Where-Object { $_ -and $_.StartsWith("$DemoProject-") })
        Volumes    = @(& docker volume ls --filter $filter --format '{{.Name}}' |
                Where-Object { $_ -and $_.StartsWith("$DemoProject" + '_') })
        Networks   = @(& docker network ls --filter $filter --format '{{.Name}}' |
                Where-Object { $_ -and $_.StartsWith("$DemoProject" + '_') })
    }
}

function Get-MainSnapshot {
    # Empreinte des ressources du projet principal, pour prouver qu'aucun script ne les touche.
    $filter = "label=$ProjectLabel=$MainProject"
    $containers = @(& docker ps -a --filter $filter --format '{{.Names}} {{.ID}} {{.State}}' | Sort-Object)
    $volumes = @(& docker volume ls --filter $filter --format '{{.Name}}' | Sort-Object)
    return (($containers + $volumes) -join ';')
}
