<#
.SYNOPSIS
    Vérifie automatiquement la démonstration MeteoFlow (D-72).
.DESCRIPTION
    Attend la fin du rejeu (délai configurable), puis contrôle PostgreSQL, Redis, Kafka et le statut
    du producteur avec le vérificateur Python du projet, l'isolement réseau et le tableau de bord.
    Codes de sortie : 0 conforme, 1 échec, 3 démonstration encore en cours (avec -NoWait).
.PARAMETER Port
    Port local du tableau de bord (8501 par défaut).
.PARAMETER TimeoutSeconds
    Délai maximal d'attente de la fin du rejeu (300 s par défaut).
.PARAMETER NoWait
    Contrôle immédiat, sans attendre la fin du rejeu.
#>
param(
    [int]$Port = 8501,
    [int]$TimeoutSeconds = 300,
    [switch]$NoWait
)
. (Join-Path $PSScriptRoot 'common.ps1')
Assert-DemoProject
Set-DemoPort $Port
$started = Get-Date

function Invoke-Verifier {
    # Vérificateur métier exécuté dans le projet de démonstration (réseau interne, volumes de la démo).
    $output = & docker compose --project-directory $Root -p $DemoProject @ComposeFiles `
        run --rm --no-deps -T producer python -m src.demo.verify 2>$null
    return [pscustomobject]@{ Code = $LASTEXITCODE; Output = @($output) }
}

Write-Step "Vérification du projet $DemoProject"
Assert-Docker
foreach ($service in 'postgres', 'kafka', 'redis', 'consumer', 'dashboard', 'access') {
    $state = Get-DemoContainerState $service
    if (-not $state) { Exit-Demo "service $service absent : lancer d'abord scripts\demo\start.ps1." }
    if ($state.Status -ne 'running') { Exit-Demo "service $service arrêté ($($state.Status)) : démonstration non active." }
}

$deadline = $started.AddSeconds($TimeoutSeconds)
while ($true) {
    $result = Invoke-Verifier
    if ($result.Code -ne 3) { break }
    $producer = Get-DemoContainerState 'producer'
    if ($producer -and $producer.Status -eq 'exited' -and $producer.ExitCode -ne 0) {
        $result.Output | Out-Host
        Exit-Demo "le producteur s'est arrêté en erreur (code $($producer.ExitCode)) : démonstration échouée."
    }
    $consumer = Get-DemoContainerState 'consumer'
    if (-not $consumer -or $consumer.Status -ne 'running') {
        $result.Output | Out-Host
        Exit-Demo 'le consommateur ne fonctionne plus : démonstration échouée.'
    }
    $progress = ($result.Output | Select-String '^BILAN' | Select-Object -Last 1)
    if ($NoWait) {
        $result.Output | Out-Host
        Write-Host "DÉMONSTRATION EN COURS : rejeu non terminé, relancer la vérification plus tard." -ForegroundColor Yellow
        exit 3
    }
    if ((Get-Date) -gt $deadline) {
        $result.Output | Out-Host
        Exit-Demo "rejeu non terminé après $TimeoutSeconds s : démonstration échouée ou bloquée."
    }
    Write-Host ("    rejeu en cours ({0:N0} s) {1}" -f ((Get-Date) - $started).TotalSeconds, $progress)
    Start-Sleep -Seconds 5
}
$result.Output | Out-Host
$failed = $result.Code -ne 0

Write-Step 'Isolement réseau'
$internal = (& docker network inspect -f '{{.Internal}}' "${DemoProject}_network" 2>$null)
if ("$internal".Trim() -eq 'true') { Write-Ok "réseau ${DemoProject}_network interne (sans sortie)" }
else { Write-Host "    [ÉCHEC] réseau ${DemoProject}_network non interne" -ForegroundColor Red; $failed = $true }
foreach ($service in 'postgres', 'kafka', 'redis') {
    $networks = (& docker inspect -f '{{range $k, $v := .NetworkSettings.Networks}}{{$k}} {{end}}' "$DemoProject-$service-1").Trim()
    if ($networks -eq "${DemoProject}_network") { Write-Ok "$service relié au seul réseau interne" }
    else { Write-Host "    [ÉCHEC] $service relié à : $networks" -ForegroundColor Red; $failed = $true }
}
foreach ($service in 'consumer', 'dashboard', 'access') {
    # Une erreur de Docker ou de Python ne prouve pas l'isolement.
    $probe = @'
import errno, socket, sys
try:
    socket.create_connection(('1.1.1.1', 443), 5).close()
except OSError as error:
    sys.exit(42 if error.errno == errno.ENETUNREACH else 1)
'@
    & docker compose --project-directory $Root -p $DemoProject @ComposeFiles exec -T $service python -c $probe
    if ($LASTEXITCODE -eq 42) { Write-Ok "$service : réseau externe inaccessible" }
    elseif ($LASTEXITCODE -eq 0) { Write-Host "    [ÉCHEC] $service atteint Internet" -ForegroundColor Red; $failed = $true }
    else { Write-Host "    [ÉCHEC] $service : sonde réseau non concluante" -ForegroundColor Red; $failed = $true }
}

Write-Step 'Tableau de bord Streamlit'
foreach ($service in 'dashboard', 'access') {
    $state = Get-DemoContainerState $service
    if ($state.Health -eq 'healthy') { Write-Ok "service $service sain" }
    else { Write-Host "    [ÉCHEC] service $service : $($state.Health)" -ForegroundColor Red; $failed = $true }
}
try {
    $health = Invoke-WebRequest -UseBasicParsing -TimeoutSec 10 "http://127.0.0.1:$Port/_stcore/health"
    $page = Invoke-WebRequest -UseBasicParsing -TimeoutSec 10 "http://localhost:$Port/"
    if ($health.Content -eq 'ok' -and $page.StatusCode -eq 200) {
        Write-Ok "http://localhost:$Port répond (HTTP $($page.StatusCode), santé « $($health.Content) »)"
    } else { Write-Host '    [ÉCHEC] réponse HTTP inattendue' -ForegroundColor Red; $failed = $true }
} catch {
    Write-Host "    [ÉCHEC] http://localhost:$Port injoignable : $($_.Exception.Message)" -ForegroundColor Red
    $failed = $true
}

$elapsed = ((Get-Date) - $started).TotalSeconds
if ($failed) { Write-Host ("VÉRIFICATION ÉCHOUÉE ({0:N0} s)" -f $elapsed) -ForegroundColor Red; exit 1 }
Write-Host ("DÉMONSTRATION CONFORME ({0:N0} s)" -f $elapsed) -ForegroundColor Green
exit 0
