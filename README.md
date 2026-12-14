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
- Étape 06 — producteur et consommateur Kafka, rejeu hors ligne et collecte live.

Les indicateurs Redis (étape 07) et le tableau de bord restent à réaliser. [requirements.txt](requirements.txt) fixe les dépendances directes résolues dans Python 3.12.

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

## Traitement en flux

Les services `producer` et `consumer` utilisent l'image Python commune et appartiennent au profil Compose `stream`, avec le batch dont ils attendent la fin. Ils attendent aussi PostgreSQL et Kafka sains et la création des topics. Le socle seul (`docker compose up -d --wait`) ne lance donc aucun rejeu.

```powershell
docker compose --profile stream up -d --build
docker compose logs -f producer consumer
```

**Mode `replay` (par défaut, hors ligne).** Le producteur lit uniquement `data/replay/`. Il contrôle les empreintes SHA-256 du manifeste et vérifie que les 240 mesures réservées correspondent exactement aux réponses originales d'Open-Meteo Archive. Il publie ensuite 48 groupes horaires de cinq villes, un groupe toutes les 2 secondes, avec les valeurs et horodatages d'origine (`source=archive`, `mode=replay`), sans interpolation. Il s'arrête après confirmation des 240 publications. Il n'est relancé qu'après une sortie en erreur (`on-failure:3`) : un rejeu réussi n'est pas recommencé. Pour rejouer volontairement : `docker compose --profile stream up -d producer`.

**Mode `live`.** Le producteur interroge Open-Meteo Forecast (conditions actuelles en °C, %, km/h) pour les cinq villes, au démarrage puis toutes les 900 secondes. Il utilise l'horodatage fourni par l'API (`source=current`, `mode=live`). Les appels HTTP sont réessayés un nombre limité de fois ; une ville en échec n'empêche pas la publication des autres. Chaque réponse brute est conservée dans `data/raw/current-*.jsonl`, et une réponse inexploitable est publiée dans `meteo.rejects`.

```powershell
docker compose --profile stream run --rm -T -e APP_MODE=live producer python -m src.streaming.producer --once
```

**Publication.** Le producteur utilise `acks=all` et `enable.idempotence=true`, sur le topic `meteo.measurements` (3 partitions) avec la clé `station_id`. Une publication n'est comptée qu'après son rapport de livraison (`poll` et `flush`) ; un message non confirmé est une erreur.

**Consommation et offsets.** Le groupe `KAFKA_CONSUMER_GROUP` (`meteo-consumer`) fonctionne avec `enable.auto.commit=false`, `enable.auto.offset.store=false` et `auto.offset.reset=earliest`. Chaque message est traité seul, dans l'ordre de sa partition :

1. décodage UTF-8 et validation du JSON ;
2. contrôle du schéma, de la clé, des champs et des horodatages UTC ;
3. `INSERT ... ON CONFLICT DO UPDATE` sur la clé `(station_id, observed_at, source)` dans une transaction dédiée, sans réécrire une ligne inchangée ;
4. commit Kafka synchrone de l'offset suivant, après confirmation de la transaction, avec vérification du résultat.

La garantie est « au moins une fois » avec une persistance idempotente, et non « exactement une fois » de bout en bout. Un message relu après une interruption entre le commit SQL et le commit Kafka ne crée pas de doublon. Une erreur temporaire (PostgreSQL, commit, publication d'un rejet) est réessayée `STREAM_MAX_ATTEMPTS` fois avec un délai croissant. Si elle persiste, le consommateur s'arrête avec le code 1 sans valider l'offset ni lire les messages suivants ; Docker le relance (`unless-stopped`) et il reprend au dernier offset validé. Le consommateur reste actif après la fin du rejeu. L'intégration de Redis s'insérera à l'étape 07, avant la validation de l'offset.

**Rejets du flux.** Un message définitivement invalide est publié dans `meteo.rejects`, jamais dans la table `rejects` du batch. Le rejet conserve le contenu original (texte UTF-8, ou base64 s'il n'est pas décodable), la clé, le motif, le topic, la partition, l'offset et la date UTC. Son identifiant stable `topic:partition:offset` sert de clé Kafka. L'offset d'origine n'est validé qu'après la confirmation du rejet ; si la publication échoue, il ne l'est pas.

**Arrêt.** SIGINT et SIGTERM déclenchent un arrêt propre. Le producteur termine le groupe en cours et vide les publications en attente ; le consommateur termine le message en cours. Les connexions Kafka et PostgreSQL sont ensuite fermées.

### Contrôles réalisés

Les contrôles suivants ont été exécutés dans des projets Compose isolés (`-p meteoflow-s06`). Le réseau porte le nom du projet, ce qui préserve les volumes principaux.

```powershell
docker compose -p meteoflow-s06 up -d --wait
docker compose -p meteoflow-s06 run --rm -T batch
docker compose -p meteoflow-s06 run --rm -T -v "${PWD}/tests:/app/tests:ro" batch python -m pytest -p no:cacheprovider tests
docker compose -p meteoflow-s06 --profile stream up -d
docker compose -p meteoflow-s06 --profile stream down -v
```

| Contrôle | Résultat |
|---|---|
| Tests automatisés | 45 réussis (unitaires et intégration Kafka/PostgreSQL réels) |
| Premier rejeu | 240/240 publications confirmées en 94,0 s ; 3 600 → 3 840 mesures, 768 par ville, aucun doublon, aucun rejet, retard nul sur les 3 partitions |
| Second rejeu | 240 messages relus, 240 `unchanged`, toujours 3 840 mesures distinctes |
| Panne PostgreSQL | 5 tentatives, arrêt avec le code 1, offsets inchangés, relance Docker puis reprise jusqu'à un retard nul |
| Messages invalides | `out_of_range:humidity_pct` et `station_key_mismatch` publiés et confirmés dans `meteo.rejects`, puis offsets validés |
| Rejeu sans Internet | réseau Docker `internal`, volumes vides : batch 3 600, rejeu 240/240, 3 840 mesures |
| Cycle live réel | 5 villes collectées et confirmées ; une seconde collecte du même quart d'heure ne modifie rien |
| Arrêt propre | SIGINT sur le producteur et SIGTERM sur le consommateur : code 0, aucun message en attente |

## Répartition du travail

Travail individuel — GHABI Malek

## Utilisation de l’intelligence artificielle

Un assistant IA a aidé à structurer et rédiger le cadrage et à repérer les informations dans la documentation officielle d’Open-Meteo. Des assistants de programmation (Codex, puis Claude Code à partir de l’étape 06) ont participé à l’écriture du code, des tests et de la documentation, et ont exécuté les contrôles décrits ici. Les choix validés par l’auteur sont consignés dans le registre. La validation des livrables et des choix de conception relève de l’auteur.
