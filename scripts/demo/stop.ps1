<#
.SYNOPSIS
    Arrête la démonstration MeteoFlow sans supprimer ses volumes (D-74).
#>
param()
. (Join-Path $PSScriptRoot 'common.ps1')
Assert-DemoProject

Write-Step "Arrêt du projet $DemoProject (volumes conservés)"
Assert-Docker
$resources = Get-DemoResources
if ($resources.Containers.Count -eq 0) { Write-Ok 'aucun conteneur de démonstration : rien à arrêter'; exit 0 }
$code = Invoke-DemoCompose stop
if ($code -ne 0) { Exit-Demo "échec de l'arrêt (code $code)." }
Write-Ok ("{0} conteneur(s) arrêté(s) ; volumes conservés : {1}" -f $resources.Containers.Count, ($resources.Volumes -join ', '))
Write-Host 'Reprise : scripts\demo\start.ps1    Remise à zéro : scripts\demo\reset.ps1'
exit 0
