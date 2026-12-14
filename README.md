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

Le pipeline applicatif et le jeu de rejeu restent à réaliser. [requirements.txt](requirements.txt) fixe les dépendances directes résolues dans Python 3.12.

## Démarrer le socle technique

1. Copier `.env.example` vers `.env` et définir un mot de passe PostgreSQL local. Le fichier `.env` est ignoré par Git.
2. Exécuter `docker compose config --quiet`, puis `docker compose up -d --wait`. PostgreSQL, Kafka et Redis démarrent sur un réseau Docker dédié. Le service `kafka-init` crée et contrôle les deux topics, puis s’arrête.
3. Exécuter `docker compose run --rm --build diagnostic` pour vérifier la connexion aux trois services.

La première installation requiert Internet pour les images et les dépendances. Une fois les images construites et la configuration locale préparée, le socle démarre hors ligne avec `docker compose up -d --wait --pull never`. Aucun port d’infrastructure n’est publié sur l’hôte.

PostgreSQL exécute [sql/init.sql](sql/init.sql) automatiquement lors de l’initialisation d’un volume vide. Un volume existant conserve ses données et requiert une intervention explicite pour toute évolution du schéma.

Pour les tests sous PowerShell, monter le dossier de tests dans le conteneur de diagnostic.

```powershell
docker compose run --rm -v "${PWD}/tests:/app/tests:ro" diagnostic python -m pytest -p no:cacheprovider
```

## Répartition du travail

Travail individuel — GHABI Malek

## Utilisation de l’intelligence artificielle

Un assistant IA a aidé à structurer et rédiger le cadrage et à repérer les informations dans la documentation officielle d’Open-Meteo. Les choix validés sont consignés dans le registre. La validation des livrables et des choix de conception relève de l’auteur.
