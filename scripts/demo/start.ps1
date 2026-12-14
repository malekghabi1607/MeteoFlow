<#
.SYNOPSIS
    Démarre la démonstration hors ligne MeteoFlow (D-67, D-68, D-73).
.DESCRIPTION
    Lance le projet isolé meteoflow-demo, en mode replay, sur un réseau sans accès Internet,
    sans téléchargement ni reconstruction d'image. Le tableau de bord reste accessible en local.
.PARAMETER Port
    Port local du tableau de bord (8501 par défaut).
.PARAMETER TimeoutSeconds
    Délai maximal d'attente du tableau de bord (180 s par défaut).
#>
param(
    [int]$Port = 8501,
    [int]$TimeoutSeconds = 180
)
. (Join-Path $PSScriptRoot 'common.ps1')
Assert-DemoProject
Set-DemoPort $Port
$started = Get-Date

Write-Step 'Contrôles préalables'
Assert-Docker
Assert-EnvFile
$missing = Get-MissingImages
if ($missing.Count -gt 0) {
    Exit-Demo ("image manquante : {0}. Lancer d'abord scripts\demo\prepare.ps1 avec Internet." -f ($missing -join ', '))
}
Write-Ok 'images présentes localement, aucun téléchargement nécessaire'
$problem = Test-Manifest (Join-Path $Root 'data\replay')
if ($problem) { Exit-Demo "jeu historique non conforme : $problem" }

$access = Get-DemoContainerState 'access'
if (-not ($access -and $access.Status -eq 'running') -and -not (Test-PortFree $Port)) {
    Exit-Demo "le port $Port est déjà utilisé sur cette machine. Relancer avec un autre port : scripts\demo\start.ps1 -Port 8502"
}

Write-Step "Démarrage du projet $DemoProject (mode replay, réseau sans Internet)"
$code = Invoke-DemoCompose up -d --pull never --no-build
if ($code -ne 0) { Exit-Demo "échec du démarrage (code $code). Voir : docker compose -p $DemoProject logs" }

Write-Step 'Attente du tableau de bord'
$deadline = (Get-Date).AddSeconds($TimeoutSeconds)
while ($true) {
    $dashboard = Get-DemoContainerState 'dashboard'
    $access = Get-DemoContainerState 'access'
    if ($dashboard -and $access -and $dashboard.Health -eq 'healthy' -and $access.Health -eq 'healthy') { break }
    $batch = Get-DemoContainerState 'batch'
    if ($batch -and $batch.Status -eq 'exited' -and $batch.ExitCode -ne 0) {
        Exit-Demo "le batch a échoué (code $($batch.ExitCode)). Voir : docker compose -p $DemoProject logs batch"
    }
    if ((Get-Date) -gt $deadline) { Exit-Demo "tableau de bord indisponible après $TimeoutSeconds s." }
    Start-Sleep -Seconds 2
}
Write-Ok ("tableau de bord prêt en {0:N0} s" -f ((Get-Date) - $started).TotalSeconds)
Write-Host ''
Write-Host "Tableau de bord : http://localhost:$Port" -ForegroundColor Green
Write-Host 'Le rejeu des 240 mesures dure environ 94 s ; le compteur passe de 3 600 à 3 840.'
Write-Host "Vérification : scripts\demo\verify.ps1 -Port $Port    Arrêt : scripts\demo\stop.ps1"
exit 0
