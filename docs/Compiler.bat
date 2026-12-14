@echo off
setlocal EnableDelayedExpansion
chcp 65001 >nul
rem =====================================================================
rem  Compile tous les documents de Documents\ avec XeLaTeX.
rem  - PDF generes dans PDF\
rem  - Fichiers intermediaires dans le dossier temporaire de Windows,
rem    supprimes apres chaque compilation.
rem  Prerequis : MiKTeX ou TeX Live (xelatex dans le PATH).
rem =====================================================================
set "RACINE=%~dp0"
set "SOURCES=%RACINE%Documents"
set "SORTIE=%RACINE%PDF"
if not exist "%SORTIE%" mkdir "%SORTIE%"

where xelatex >nul 2>nul
if errorlevel 1 (
  echo [ERREUR] xelatex introuvable. Installez MiKTeX ou TeX Live.
  pause
  exit /b 1
)

set ECHECS=0
pushd "%SOURCES%"
for %%F in (*.tex) do (
  set "NOM=%%~nF"
  set "TEMPO=%TEMP%\toolkit-!NOM!-!RANDOM!"
  mkdir "!TEMPO!"
  echo Compilation de !NOM! ...
  set OK=1
  for /L %%P in (1,1,3) do (
    xelatex -interaction=nonstopmode -halt-on-error -output-directory="!TEMPO!" "%%F" >nul 2>&1
    if errorlevel 1 set OK=0
  )
  if "!OK!"=="1" (
    copy /Y "!TEMPO!\!NOM!.pdf" "%SORTIE%\!NOM!.pdf" >nul
    echo   OK : PDF\!NOM!.pdf
  ) else (
    set /a ECHECS+=1
    copy /Y "!TEMPO!\!NOM!.log" "%SORTIE%\!NOM!-erreur.log" >nul 2>nul
    echo   ECHEC : voir PDF\!NOM!-erreur.log
  )
  rmdir /S /Q "!TEMPO!"
)
popd

echo.
if %ECHECS%==0 (echo Tous les documents ont ete generes dans PDF\) else (echo %ECHECS% document^(s^) en erreur.)
pause
endlocal
