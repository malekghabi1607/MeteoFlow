<#
.SYNOPSIS
    Réinitialise la démonstration MeteoFlow après confirmation explicite (D-70).
.DESCRIPTION
    Supprime uniquement les conteneurs, réseaux et volumes portant le label
    com.docker.compose.project=meteoflow-demo, dont l'état du rejeu (volume raw_data de la démo).
    Le projet principal n'est jamais concerné. Aucune commande prune ni suppression globale.
.PARAMETER Confirmation
    Réponse à la demande de confirmation (pour un usage non interactif) : taper meteoflow-demo.
#>
param([string]$Confirmation)
. (Join-Path $PSScriptRoot 'common.ps1')
Assert-DemoProject

Write-Step "Réinitialisation du projet $DemoProject"
Assert-Docker
$resources = Get-DemoResources
$total = $resources.Containers.Count + $resources.Volumes.Count + $resources.Networks.Count
if ($total -eq 0) { Write-Ok 'aucune ressource de démonstration : rien à réinitialiser'; exit 0 }

# Double contrôle : nom préfixé et label exact, sinon refus.
foreach ($volume in $resources.Volumes) {
    $label = ((& docker volume inspect --format '{{json .Labels}}' $volume) | ConvertFrom-Json).$ProjectLabel
    if ($label -ne $DemoProject -or -not $volume.StartsWith("$DemoProject" + '_')) {
        Exit-Demo "volume $volume sans le label $DemoProject : opération refusée."
    }
}
foreach ($container in $resources.Containers) {
    $label = ((& docker inspect --format '{{json .Config.Labels}}' $container) | ConvertFrom-Json).$ProjectLabel
    if ($label -ne $DemoProject) { Exit-Demo "conteneur $container hors du projet $DemoProject : opération refusée." }
}

Write-Host 'Ressources qui seront supprimées :' -ForegroundColor Yellow
foreach ($name in $resources.Containers) { Write-Host "    conteneur : $name" }
foreach ($name in $resources.Networks) { Write-Host "    réseau    : $name" }
foreach ($name in $resources.Volumes) { Write-Host "    volume    : $name" }
Write-Host "Les données de démonstration (PostgreSQL, Kafka, Redis, statut du rejeu) seront perdues."
Write-Host "Le projet principal '$MainProject' n'est pas concerné."

if (-not $PSBoundParameters.ContainsKey('Confirmation')) { $Confirmation = Read-Host "Taper $DemoProject pour confirmer" }
if ($Confirmation -ne $DemoProject) {
    Write-Host 'Réinitialisation annulée : aucune ressource supprimée.' -ForegroundColor Yellow
    exit 2
}

$before = Get-MainSnapshot
$code = Invoke-DemoCompose down --volumes --remove-orphans --timeout 20
if ($code -ne 0) { Exit-Demo "échec de la suppression (code $code)." }
# Ressources résiduelles de la démo, supprimées une à une par leur nom.
$left = Get-DemoResources
foreach ($name in $left.Containers) { & docker rm -f $name | Out-Null }
foreach ($name in $left.Networks) { & docker network rm $name | Out-Null }
foreach ($name in $left.Volumes) { & docker volume rm $name | Out-Null }
$left = Get-DemoResources
if (($left.Containers.Count + $left.Volumes.Count + $left.Networks.Count) -ne 0) { Exit-Demo 'des ressources de démonstration subsistent.' }
if ((Get-MainSnapshot) -ne $before) { Exit-Demo 'les ressources du projet principal ont changé pendant la réinitialisation.' }
Write-Ok "$total ressource(s) supprimée(s) ; projet principal inchangé"
Write-Host 'Nouvelle démonstration : scripts\demo\start.ps1'
exit 0
