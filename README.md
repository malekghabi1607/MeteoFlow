# MeteoFlow

MeteoFlow est un projet de collecte, de traitement, de stockage et de visualisation des données météorologiques. Il est réalisé dans le cadre du module Bases de données relationnelles et NoSQL du Master 1 IASI, année 2026–2027, enseigné par Massamba Gueye.

**Auteur** — GHABI Malek

## Objectifs et périmètre

Le projet prévoit de récupérer au moins 30 jours d’historique et d’interroger [Open-Meteo](https://open-meteo.com/en/docs) toutes les 15 minutes pour Paris, Lille, Lyon, Annecy et Genève. Les variables retenues sont la température, l’humidité relative et la vitesse du vent.

Le traitement par lots doit conserver les données brutes, les valider et les charger dans PostgreSQL. Le flux Kafka doit traiter les conditions actuelles, alimenter le stockage et mettre à jour les indicateurs Redis. Les vues prévues couvrent l’historique, les dernières valeurs, les indicateurs et la comparaison des villes. Un mode hors ligne doit rejouer l’historique toutes les 2 secondes.

## Technologies prévues

Python, Apache Kafka, PostgreSQL, Redis, Streamlit, Docker Compose, Git, GitHub et JSON Lines.

## Cadrage

- [Cadrage du projet et étude Open-Meteo](docs/PDF/01-Cadrage.pdf)
- [Registre des décisions](docs/PDF/02-Decisions.pdf)
- [Conception](docs/PDF/03-Conception.pdf)
- [Architecture](docs/PDF/04-Architecture.pdf)
- [Modèle de données](docs/PDF/05-Modele-Donnees.pdf)
- [Documentation Open-Meteo](https://open-meteo.com/en/docs), [API historique](https://open-meteo.com/en/docs/historical-weather-api) et [conditions de l’offre](https://open-meteo.com/en/pricing)

Les cinq PDF et leurs sources dans `docs/Documents/` constituent la documentation de référence. Le sujet officiel `sujet_projet_final V3(1).pdf` et le guide `Guide_Projet_Final_M1_IASI.pdf` sont attendus dans `docs/`.

## État d’avancement

- Étape 00 — environnement local initialisé.
- Étapes 01 et 02 — cadrage et conception documentés.
- Étape 03 — décisions clôturées, dossiers techniques et fichiers de préparation disponibles.
- Étape 04 — socle Python 3.12, PostgreSQL 16, Kafka KRaft et Redis 7.4.
- Étape 05 — batch Open-Meteo, archive JSONL et jeu de simulation versionné.

Le streaming, les indicateurs Redis et le tableau de bord restent à réaliser. [requirements.txt](requirements.txt) fixe les dépendances directes résolues dans Python 3.12.

## Démarrer le socle technique

1. Copier `.env.example` vers `.env` et définir un mot de passe PostgreSQL local. Le fichier `.env` est ignoré par Git.
2. Exécuter `docker compose config --quiet`, puis `docker compose up -d --wait`. PostgreSQL, Kafka et Redis démarrent sur un réseau Docker dédié. Le service `kafka-init` crée et contrôle les deux topics, puis s’arrête.
3. Exécuter `docker compose run --rm --build diagnostic` pour vérifier la connexion aux trois services.

La première installation requiert Internet pour les images et les dépendances. Une fois les images construites et la configuration locale préparée, le socle démarre hors ligne avec `docker compose up -d --wait --pull never`. Aucun port d’infrastructure n’est publié sur l’hôte.

PostgreSQL exécute [sql/init.sql](sql/init.sql) automatiquement lors de l’initialisation d’un volume vide. Un volume existant conserve ses données et requiert une intervention explicite pour toute évolution du schéma.

Pour les tests sous PowerShell, monter le dossier de tests dans le conteneur de diagnostic.

```powershell
docker compose run --rm --build -v "${PWD}/tests:/app/tests:ro" batch python -m pytest -p no:cacheprovider tests/unit tests/integration/test_infrastructure.py
```

## Traitement par lots

Le [manifeste](data/replay/manifest.json) décrit **3 840 mesures horaires réelles** du **12 novembre au 13 décembre 2026 UTC**, dont **3 600 mesures initiales** jusqu'au 11 décembre inclus et **240 mesures réservées au rejeu** les 12 et 13 décembre. Les réponses d'origine et le fichier de rejeu sont accompagnés de leurs empreintes SHA-256. Données météo fournies par [Open-Meteo](https://open-meteo.com/) sous [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). Le fichier de rejeu extrait les deux derniers jours et normalise les dates en UTC.

```powershell
docker compose build batch
docker compose run --rm -T batch
```

Avec `APP_MODE=replay` (par défaut), le service charge le jeu local hors ligne et réserve les deux derniers jours au futur producteur Kafka. Chaque exécution conserve un fichier JSONL dans le volume local `raw_data`, monté sur `/app/data/raw`.

En mode réel, la commande suivante fixe la date de fin. Sans `--end-date`, le batch recherche le dernier jour UTC complet commun aux cinq villes.

```powershell
docker compose run --rm -T -e APP_MODE=live batch python -m src.batch live --end-date 2026-12-13
```

Le traitement vérifie le dernier horodatage et les trous par station pour la source `archive`. Il redemande les journées nécessaires, y compris celles d'une mesure précédemment rejetée. Les écritures et les rejets sont traités dans une transaction par ville. Une relance avec les mêmes valeurs ne modifie pas les lignes existantes. En cas d'échec, les autres villes sont traitées et le service retourne un code non nul.

Exécuter `tests/integration/test_batch_storage.py` sur une base PostgreSQL de test isolée.

## Répartition du travail

Travail individuel — GHABI Malek

## Utilisation de l’intelligence artificielle

Un assistant IA a aidé à structurer et rédiger le cadrage et à repérer les informations dans la documentation officielle d’Open-Meteo. Les choix validés sont consignés dans le registre. La validation des livrables et des choix de conception relève de l’auteur.
