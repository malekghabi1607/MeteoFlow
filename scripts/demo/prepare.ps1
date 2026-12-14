<#
.SYNOPSIS
    Prépare la démonstration MeteoFlow (D-71, D-73) : à lancer une fois, avec Internet.
.DESCRIPTION
    Contrôle Docker et Docker Compose, le fichier .env, le manifeste SHA-256 du jeu historique,
    précharge les images d'infrastructure, construit l'image meteoflow-python, valide la
    configuration Compose de démonstration et la disponibilité du port.
.PARAMETER Port
    Port local du tableau de bord (8501 par défaut).
.PARAMETER ReplayDir
    Dossier du jeu historique à contrôler (data/replay par défaut).
.PARAMETER SkipImages
    Ne télécharge ni ne construit aucune image ; vérifie seulement leur présence.
#>
param(
    [int]$Port = 8501,
    [string]$ReplayDir = '',
    [switch]$SkipImages
)
. (Join-Path $PSScriptRoot 'common.ps1')
Assert-DemoProject
Set-DemoPort $Port
if (-not $ReplayDir) { $ReplayDir = Join-Path $Root 'data\replay' }
$started = Get-Date

Write-Step 'Contrôle de Docker'
Assert-Docker
Assert-EnvFile

Write-Step "Contrôle du jeu historique ($ReplayDir)"
$problem = Test-Manifest $ReplayDir
if ($problem) { Exit-Demo "jeu historique non conforme : $problem" }

Write-Step 'Préparation des images (Internet requis si elles sont absentes)'
if ($SkipImages) {
    Write-Warn 'préparation des images ignorée (-SkipImages)'
} else {
    foreach ($image in $RequiredImages | Where-Object { $_ -ne 'meteoflow-python' }) {
        & docker image inspect --format '{{.Id}}' $image 2>$null | Out-Null
        if ($LASTEXITCODE -eq 0) { Write-Ok "$image déjà présente"; continue }
        & docker pull $image | Out-Host
        if ($LASTEXITCODE -ne 0) { Exit-Demo "téléchargement impossible : $image (connexion Internet requise)." }
        Write-Ok "$image téléchargée"
    }
    # docker build plutôt que compose build : l'image, partagée avec le projet principal, ne reçoit aucun
    # label de projet Compose (un conteneur lancé à la main ne passe pas pour un conteneur de démonstration).
    & docker build --quiet -t meteoflow-python $Root | Out-Host
    if ($LASTEXITCODE -ne 0) { Exit-Demo 'construction de meteoflow-python impossible.' }
    Write-Ok 'image meteoflow-python construite'
}
$missing = Get-MissingImages
if ($missing.Count -gt 0) { Exit-Demo ("images manquantes : {0}" -f ($missing -join ', ')) }
Write-Ok ("images disponibles localement : {0}" -f ($RequiredImages -join ', '))

Write-Step 'Contrôle de la configuration Compose de démonstration'
$code = Invoke-DemoCompose config --quiet
if ($code -ne 0) { Exit-Demo 'configuration Compose invalide.' }
Write-Ok "configuration valide pour le projet $DemoProject"

Write-Step "Contrôle du port $Port"
$access = Get-DemoContainerState 'access'
if ($access -and $access.Status -eq 'running') {
    Write-Ok "port $Port déjà utilisé par la démonstration en cours"
} elseif (Test-PortFree $Port) {
    Write-Ok "port $Port libre"
} else {
    Write-Warn "port $Port occupé : lancer start.ps1 -Port <autre port>, par exemple 8502"
}

Write-Host ("Préparation terminée en {0:N0} s. Démarrage hors ligne : scripts\demo\start.ps1" -f ((Get-Date) - $started).TotalSeconds) -ForegroundColor Green
exit 0
