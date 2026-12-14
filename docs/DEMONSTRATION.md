# Démonstration hors ligne de MeteoFlow

Ce guide lance MeteoFlow dans un projet Docker isolé, `meteoflow-demo`, sans accès Internet. Le tableau de bord affiche 3 600 mesures historiques réelles, puis les 240 mesures du rejeu, jusqu'à 3 840. Décisions D-67 à D-74.

Le projet principal `meteoflow` n'est jamais arrêté, modifié ni supprimé. Ses données et ses volumes ne sont pas utilisés.

## 1. Prérequis

- Windows ou macOS avec Docker Desktop démarré en mode conteneurs Linux. Docker Compose v2.24 ou plus récent est requis pour `!reset`.
- Le dépôt cloné et un fichier `.env` copié depuis `.env.example`, avec un mot de passe dans `POSTGRES_PASSWORD`.
- Le port local 8501 libre, ou un autre port choisi avec `-Port`.

Sous macOS avec PowerShell 7, lancer depuis la racine du dépôt les commandes suivantes dans le Terminal. Utiliser le même port à chaque étape si le port par défaut est occupé.

```sh
pwsh -NoProfile -File ./scripts/demo/prepare.ps1 -Port 8502
pwsh -NoProfile -File ./scripts/demo/start.ps1 -Port 8502
pwsh -NoProfile -File ./scripts/demo/verify.ps1 -Port 8502
# Après la présentation
pwsh -NoProfile -File ./scripts/demo/stop.ps1
```

Sous Windows, les exemples suivants supposent une console PowerShell ouverte à la racine du dépôt. Les scripts sont dans `scripts/demo/` et peuvent être lancés depuis n'importe quel dossier. Si la stratégie d'exécution bloque les scripts, préfixer chaque commande par `powershell -ExecutionPolicy Bypass -File`, par exemple :

```powershell
powershell -ExecutionPolicy Bypass -File scripts\demo\start.ps1
```

## 2. Installation initiale, avec Internet, une seule fois

```powershell
scripts\demo\prepare.ps1
```

Ce script :

- contrôle Docker, Docker Compose et le fichier `.env`, sans afficher le mot de passe ;
- vérifie les empreintes SHA-256 du jeu historique `data/replay/` d'après `manifest.json` ;
- télécharge les images `postgres:16-alpine`, `apache/kafka:3.9.0` et `redis:7.4-alpine` si elles sont absentes ;
- construit l'image `meteoflow-python` ;
- valide la configuration Compose et la disponibilité du port.

Après cette étape, plus aucun téléchargement n'est nécessaire.

## 3. Démarrage hors ligne

```powershell
scripts\demo\start.ps1              # port 8501
scripts\demo\start.ps1 -Port 8502   # si 8501 est occupé
```

Le démarrage refuse de continuer, avec un message explicite, si une image manque, si le jeu historique a été modifié ou si le port est occupé. Il utilise `--pull never --no-build` et force `APP_MODE=replay`.

Tous les services sont reliés à un réseau Docker interne, sans sortie Internet. Sous Docker Desktop, un tel réseau ne peut pas publier de port. Un relais TCP (`access`) porte donc seul le port `127.0.0.1:8501` et transmet uniquement vers le tableau de bord. Au démarrage, il supprime sa propre route vers l'extérieur, refuse de démarrer s'il reste une route par défaut IPv4 ou IPv6, puis abandonne ses privilèges sans pouvoir les regagner (`no-new-privileges`) : il ne peut pas non plus atteindre Internet.

## 4. Accès et observation

Ouvrir <http://localhost:8501>. Le tableau de bord est prêt environ 15 secondes après le lancement.

- **Vue actuelle** : le compteur « Mesures distinctes » part de 3 600 (30 jours d'historique, 720 par ville). Il monte de 5 mesures environ toutes les 2 secondes, puis s'arrête à **3 840** (768 par ville). La moyenne des dernières températures finit à **6,48 °C**.
- Le rejeu des 240 mesures dure environ **94 secondes**. Le bandeau rappelle qu'il s'agit de données historiques rejouées en temps accéléré.
- **Historique** et **Comparaison** lisent PostgreSQL ; le bouton « Actualiser maintenant » relit immédiatement les données.

## 5. Vérification automatique

```powershell
scripts\demo\verify.ps1                  # attend la fin du rejeu (300 s au plus)
scripts\demo\verify.ps1 -TimeoutSeconds 600
scripts\demo\verify.ps1 -NoWait          # état immédiat
scripts\demo\verify.ps1 -Port 8502       # si la démonstration utilise 8502
```

Le script lance le vérificateur `python -m src.demo.verify` dans le projet de démonstration. Celui-ci tire ses valeurs attendues du manifeste et du fichier de rejeu. Il contrôle :

| Domaine | Contrôles |
|---|---|
| PostgreSQL | 5 stations ; 3 840 mesures distinctes ; aucun doublon ; 768 par ville ; aucun rejet batch |
| Redis | 5 dernières mesures ; 5 villes classées ; compteur global 3 840 ; 768 par ville ; moyenne 6,48 °C ; identité avec une projection relue dans PostgreSQL |
| Kafka | topics et partitions (3 et 1) ; retard de consommation nul ; aucun message dans `meteo.rejects` ; producteur `completed` avec 240/240 publications confirmées et somme des offsets hauts au moins égale à 240 |
| Isolement | réseau interne ; PostgreSQL, Kafka et Redis sans autre réseau ; sonde IPv4 depuis le consommateur, le tableau de bord et le relais (réseau inaccessible attendu) |
| Streamlit | services `dashboard` et `access` sains ; `/_stcore/health` répond `ok` ; la page répond en HTTP 200 sur `http://localhost:<port>` |

Codes de sortie :

- **0** : conforme ;
- **1** : échec, par exemple un producteur en erreur, un consommateur arrêté ou un délai dépassé ;
- **3** : démonstration encore en cours, avec `-NoWait`.

## 6. Arrêt et réinitialisation

```powershell
scripts\demo\stop.ps1     # arrête les conteneurs, conserve les volumes
scripts\demo\reset.ps1    # supprime la démonstration après confirmation
```

`reset.ps1` liste les conteneurs, réseaux et volumes du projet `meteoflow-demo`, puis demande de taper `meteoflow-demo`. Toute autre réponse annule l'opération sans rien supprimer (code 2). Il ne retient que les ressources qui remplissent ces conditions :

- elles portent le label `com.docker.compose.project=meteoflow-demo` ;
- leur nom est préfixé par le projet ;
- pour les conteneurs, elles ont été créées par Compose.

Le script n'utilise jamais de commande `prune` ni de suppression globale. Il vérifie enfin que les ressources du projet principal n'ont pas changé. L'état du rejeu se trouve dans le volume `meteoflow-demo_raw_data`, supprimé avec les autres. Une nouvelle démonstration repart de volumes neufs.

## 7. Commandes Docker Compose équivalentes, sans PowerShell

À lancer depuis la racine du dépôt :

```sh
# installation initiale (Internet)
docker pull postgres:16-alpine && docker pull apache/kafka:3.9.0 && docker pull redis:7.4-alpine
docker build -t meteoflow-python .
# démarrage hors ligne (DASHBOARD_PORT=8502 pour un autre port)
docker compose -p meteoflow-demo -f docker-compose.yml -f docker-compose.demo.yml up -d --pull never --no-build
# vérification métier uniquement, après le rejeu (les 26 contrôles nécessitent verify.ps1)
docker compose -p meteoflow-demo -f docker-compose.yml -f docker-compose.demo.yml run --rm --no-deps -T producer python -m src.demo.verify
# arrêt, puis réinitialisation facultative qui efface les volumes de démonstration
docker compose -p meteoflow-demo -f docker-compose.yml -f docker-compose.demo.yml stop
docker compose -p meteoflow-demo -f docker-compose.yml -f docker-compose.demo.yml down --volumes
```

Ne jamais remplacer `-p meteoflow-demo` par le projet principal. Le lancement standard du projet, `docker compose up -d`, reste inchangé.

## 8. Problèmes courants

| Message ou symptôme | Solution |
|---|---|
| « Docker ne répond pas » | Démarrer Docker Desktop, attendre qu'il soit prêt, relancer |
| « image manquante » | Lancer `prepare.ps1` avec Internet |
| « le port 8501 est déjà utilisé » | `start.ps1 -Port 8502`, puis `verify.ps1 -Port 8502` |
| « jeu historique non conforme » | Restaurer `data/replay/` depuis Git : `git checkout -- data/replay` |
| « fichier .env absent » ou « POSTGRES_PASSWORD est vide » | Copier `.env.example` vers `.env` et définir le mot de passe |
| `verify.ps1` renvoie 3 | Le rejeu n'est pas terminé : relancer sans `-NoWait` |
| `verify.ps1` dépasse le délai | Consulter `docker compose -p meteoflow-demo logs producer consumer` |
| Les scripts sont bloqués par la stratégie d'exécution | Utiliser `powershell -ExecutionPolicy Bypass -File …` |

## 9. Durées mesurées

Mesures du 14 décembre 2026, sur deux démonstrations complètes depuis des volumes neufs, images déjà présentes. La seconde a été lancée sur le port 8502, avec 8501 occupé.

| Étape | Démonstration 1 | Démonstration 2 |
|---|---|---|
| `prepare.ps1` | 4 s | 4 s |
| `start.ps1`, jusqu'au tableau de bord sain | 14 s | 15 s |
| Rejeu des 240 mesures (statut du producteur) | 94,0 s | 94,0 s |
| `verify.ps1`, attente du rejeu comprise | 91 s, conforme | 92 s, conforme |
| `stop.ps1` | 6 s | 6 s |
| `reset.ps1` | 5 s | 4 s |
