# MeteoFlow

MeteoFlow est un projet de collecte, de traitement, de stockage et de visualisation des données météorologiques. Il est réalisé dans le cadre du module Bases de données relationnelles et NoSQL du Master 1 IASI, année 2026–2027, enseigné par Massamba Gueye.

**Auteur** — GHABI Malek

## Objectifs et périmètre

MeteoFlow charge 30 jours d’historique et, en mode réel, interroge [Open-Meteo](https://open-meteo.com/en/docs) toutes les 15 minutes pour Paris, Lille, Lyon, Annecy et Genève. Les variables retenues sont la température, l’humidité relative et la vitesse du vent.

Le traitement par lots conserve les données brutes, les valide et les charge dans PostgreSQL. Le flux Kafka traite les conditions actuelles, alimente le stockage et met à jour les indicateurs Redis. Les trois pages Streamlit couvrent l’historique, les dernières valeurs, les indicateurs et la comparaison des villes. Par défaut, le mode hors ligne rejoue une heure de données toutes les 2 secondes.

## Technologies

Python, Apache Kafka, PostgreSQL, Redis, Streamlit, Docker Compose, Git, GitHub et JSON Lines.

## Cadrage

**API.** [Open-Meteo](https://open-meteo.com/en/docs), gratuite et sans clé pour un usage non commercial, sans donnée personnelle (données CC BY 4.0).

- Historique : API Archive `https://archive-api.open-meteo.com/v1/archive`, au pas horaire.
- Conditions actuelles : API Forecast `https://api.open-meteo.com/v1/forecast?current=…`, au pas de 15 minutes.

**Mesures.** Les trois variables suivies sont la température à 2 m (°C), l'humidité relative à 2 m (%) et la vitesse du vent à 10 m (km/h). Elles concernent Paris, Lille, Lyon, Annecy et Genève, avec des horodatages UTC.

**Fréquences.**
- Le producteur live interroge l'API toutes les 900 secondes, soit 15 minutes, au pas des valeurs actuelles.
- Les modèles sous-jacents ne sont recalculés que toutes les une à six heures. Un appel ne garantit donc pas une mesure nouvelle, et les répétitions sont absorbées par la clé naturelle.
- Le lot charge l'historique horaire.
- Le rejeu hors ligne publie une heure de mesures toutes les 2 secondes.

**Limites de débit.**
- L'[offre gratuite](https://open-meteo.com/en/pricing) accepte 600 appels par minute, 5 000 par heure, 10 000 par jour et 300 000 par mois.
- Une requête volumineuse compte pour plusieurs appels.
- En live, le producteur fait une requête par ville et par cycle. À 96 cycles par jour, cela représente 480 requêtes HTTP hors réessais.
- Les erreurs 429 et 5xx sont réessayées un nombre limité de fois, avec une attente croissante.

**Clé naturelle.** `(station_id, observed_at, source)` : une ville, un instant UTC, une source (`archive` pour l'historique horaire, `current` pour la collecte à 15 minutes).

**Schéma relationnel** ([sql/init.sql](sql/init.sql), exécuté automatiquement à l'initialisation de PostgreSQL) :

```sql
CREATE TABLE stations (
    station_id  TEXT PRIMARY KEY,
    name        TEXT NOT NULL,
    latitude    DOUBLE PRECISION NOT NULL CHECK (latitude BETWEEN -90 AND 90),
    longitude   DOUBLE PRECISION NOT NULL CHECK (longitude BETWEEN -180 AND 180)
);

CREATE TABLE measurements (
    station_id      TEXT          NOT NULL REFERENCES stations (station_id),
    observed_at     TIMESTAMPTZ   NOT NULL,
    source          TEXT          NOT NULL CHECK (source IN ('archive', 'current')),
    temperature_c   NUMERIC(5, 2) CHECK (temperature_c BETWEEN -90 AND 60),
    humidity_pct    NUMERIC(5, 2) CHECK (humidity_pct BETWEEN 0 AND 100),
    wind_speed_kmh  NUMERIC(5, 1) CHECK (wind_speed_kmh BETWEEN 0 AND 400),
    ingested_at     TIMESTAMPTZ   NOT NULL DEFAULT now(),
    CONSTRAINT measurements_pk PRIMARY KEY (station_id, observed_at, source),
    CONSTRAINT measurements_has_value CHECK (
        COALESCE(temperature_c, humidity_pct, wind_speed_kmh) IS NOT NULL)
);
CREATE INDEX measurements_observed_at_idx ON measurements (observed_at);

CREATE TABLE rejects (
    reject_id     BIGSERIAL   PRIMARY KEY,
    station_id    TEXT,
    observed_at   TIMESTAMPTZ,
    reason        TEXT        NOT NULL,
    payload       JSONB       NOT NULL,
    payload_hash  TEXT        NOT NULL,
    rejected_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT rejects_unique UNIQUE (payload_hash, reason)
);
```

**Structures Redis.** Redis contient une projection reconstruisible de PostgreSQL (détail dans la section [Indicateurs Redis](#indicateurs-redis)) :
- un Hash `meteo:latest:<ville>` pour la dernière mesure ;
- des Hash `meteo:stats:<ville>` et `meteo:stats:global` pour les compteurs exacts et la moyenne ;
- un Sorted Set `meteo:ranking:temp` pour le classement des températures ;
- un Hash `meteo:meta` pour la version et les unités.

**Clé Kafka.** Les messages de `meteo.measurements` (3 partitions) ont pour clé `station_id`, afin que toutes les mesures d'une ville arrivent dans la même partition et soient consommées dans leur ordre de publication.

**Documentation détaillée.**

- [Cadrage du projet et étude Open-Meteo](docs/PDF/01-Cadrage.pdf)
- [Registre des décisions](docs/PDF/02-Decisions.pdf)
- [Conception](docs/PDF/03-Conception.pdf)
- [Architecture](docs/PDF/04-Architecture.pdf)
- [Modèle de données](docs/PDF/05-Modele-Donnees.pdf)
- [Guide de démonstration hors ligne](docs/DEMONSTRATION.md)
- [Rapport de validation technique et matrice de conformité au sujet](docs/VALIDATION.md)
- [Documentation Open-Meteo](https://open-meteo.com/en/docs), [API historique](https://open-meteo.com/en/docs/historical-weather-api) et [conditions de l’offre](https://open-meteo.com/en/pricing)

Les cinq PDF et leurs sources dans `docs/Documents/` constituent la documentation de référence. Le sujet officiel (`sujet_projet_final V3.pdf`) et le guide `Guide_Projet_Final_M1_IASI.pdf`, documents de l'enseignant, ne sont pas versionnés. La conformité au sujet est vérifiée dans le [rapport de validation](docs/VALIDATION.md).

## Validation

Les **109 tests pytest** couvrent notamment le chargement, la validation des messages, la reprise après incident et le tableau de bord. Les 26 contrôles de démonstration sont distincts. Le [rapport de validation](docs/VALIDATION.md) précise les environnements, les résultats et les points administratifs ouverts.

[requirements.txt](requirements.txt) fixe les dépendances directes résolues dans Python 3.12.

## Démarrer MeteoFlow

1. Depuis la racine du clone neuf, copier `.env.example` vers `.env` (`Copy-Item .env.example .env` sous PowerShell ou `cp .env.example .env` sous macOS) et définir un mot de passe PostgreSQL local. Le fichier `.env` est ignoré par Git.
2. Exécuter `docker compose config --quiet`, puis `docker compose up -d --build`. Cette commande standard démarre tout le pipeline : PostgreSQL, Kafka et Redis, la création des topics par `kafka-init`, le batch, le consommateur, le producteur en mode `replay` et le tableau de bord sur <http://localhost:8501>.
3. Exécuter `docker compose run --rm --no-deps diagnostic` pour vérifier la connexion aux trois services.

**Démonstration hors ligne.** Pour une présentation, utiliser le projet isolé `meteoflow-demo` décrit dans le [guide de démonstration](docs/DEMONSTRATION.md) : `scripts\demo\prepare.ps1` une fois avec Internet, puis `start.ps1`, `verify.ps1`, `stop.ps1` et `reset.ps1`, sans aucun téléchargement ni accès Internet des conteneurs. Le projet principal n'est jamais touché.

Pour démarrer uniquement l'infrastructure, sans batch ni rejeu :

```powershell
docker compose up -d --wait postgres kafka kafka-init redis
```

La première installation requiert Internet pour les images et les dépendances, construites sous le nom stable `meteoflow-python`. Seul le service `batch` construit cette image ; `producer`, `consumer`, `dashboard` et `diagnostic` la réutilisent sans téléchargement (`pull_policy: never`), ce qui évite l’échec aléatoire « image … already exists » de constructions parallèles sous le même nom. Le pipeline démarre ensuite hors ligne avec `docker compose up -d --pull never`. Aucun port d’infrastructure n’est publié sur l’hôte : seul le tableau de bord l’est, sur `127.0.0.1:8501` (variable `DASHBOARD_PORT`). Le réseau Docker porte le nom du projet Compose (`meteoflow_network` par défaut), ce qui permet de lancer un projet de test isolé avec `-p`.

PostgreSQL exécute [sql/init.sql](sql/init.sql) automatiquement lors de l’initialisation d’un volume vide. Un volume existant conserve ses données et requiert une intervention explicite pour toute évolution du schéma.

Pour les tests sous PowerShell, monter le dossier de tests dans le conteneur batch après démarrage de l’infrastructure.

```powershell
docker compose run --rm --build -v "${PWD}/tests:/app/tests:ro" batch python -m pytest -p no:cacheprovider tests/unit tests/integration/test_infrastructure.py
```

## Traitement par lots

Le [manifeste](data/replay/manifest.json) décrit **3 840 mesures horaires réelles** du **12 novembre au 13 décembre 2026 UTC**, dont **3 600 mesures initiales** jusqu'au 11 décembre inclus et **240 mesures réservées au rejeu** les 12 et 13 décembre. Les réponses d'origine et le fichier de rejeu sont accompagnés de leurs empreintes SHA-256. Données météo fournies par [Open-Meteo](https://open-meteo.com/) sous [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). Le fichier de rejeu extrait les deux derniers jours et normalise les dates en UTC.

```powershell
docker compose build batch
docker compose run --rm -T batch
```

Avec `APP_MODE=replay` (par défaut), le service charge le jeu local hors ligne et réserve les deux derniers jours au producteur Kafka. Chaque exécution conserve un fichier JSONL dans le volume local `raw_data`, monté sur `/app/data/raw`.

En mode réel, la commande suivante fixe la date de fin. Sans `--end-date`, le batch recherche le dernier jour UTC complet commun aux cinq villes.

```powershell
docker compose run --rm -T -e APP_MODE=live batch python -m src.batch live --end-date 2026-12-13
```

Le traitement vérifie le dernier horodatage et les trous par station pour la source `archive`. Il redemande les journées nécessaires, y compris celles d'une mesure précédemment rejetée. Les écritures et les rejets sont traités dans une transaction par ville. Une relance avec les mêmes valeurs ne modifie pas les lignes existantes. En cas d'échec, les autres villes sont traitées et le service retourne un code non nul.

Exécuter `tests/integration/test_batch_storage.py` sur une base PostgreSQL de test isolée.

## Traitement en flux

Les services `producer` et `consumer` utilisent l'image Python commune. Ils attendent PostgreSQL et Kafka sains, la création des topics et la fin du batch ; le consommateur attend aussi Redis.

```powershell
docker compose up -d --build
docker compose logs -f producer consumer
```

**Mode `replay` (par défaut, hors ligne).** Le producteur lit uniquement `data/replay/`. Il contrôle les empreintes SHA-256 du manifeste et vérifie que les 240 mesures réservées correspondent exactement aux réponses originales d'Open-Meteo Archive. Il publie ensuite 48 groupes horaires de cinq villes, un groupe toutes les 2 secondes, avec les valeurs et horodatages d'origine (`source=archive`, `mode=replay`), sans interpolation. Il s'arrête après confirmation des 240 publications. Il n'est relancé qu'après une sortie en erreur (`on-failure:3`) : un rejeu réussi n'est pas recommencé. Pour rejouer volontairement : `docker compose up -d producer`. Un arrêt par signal retourne aussi le code 0, mais le journal et le fichier `data/raw/producer-replay-status.json` du volume `raw_data` distinguent `completed` de `interrupted`.

**Mode `live`.** Le producteur interroge Open-Meteo Forecast (conditions actuelles en °C, %, km/h) pour les cinq villes, au démarrage puis toutes les 900 secondes. Il utilise l'horodatage fourni par l'API (`source=current`, `mode=live`). Les appels HTTP sont réessayés un nombre limité de fois ; une ville en échec n'empêche pas la publication des autres. Chaque réponse brute est conservée dans `data/raw/current-*.jsonl`, et une réponse inexploitable est publiée dans `meteo.rejects`.

```powershell
docker compose run --rm -T -e APP_MODE=live producer python -m src.streaming.producer --once
```

**Mode `test`.** Le producteur publie 24 groupes de mesures synthétiques reproductibles, datées du 1er janvier 2000 (`source=current`, `mode=test`), puis cinq messages volontairement invalides destinés à `meteo.rejects`. Ce mode est refusé (code 2) sur le projet Compose principal `meteoflow`, et le consommateur de ce projet rejette tout message `mode=test` (`test_mode_forbidden`). Les données synthétiques ne peuvent donc entrer que dans un projet isolé.

```powershell
docker compose -p meteoflow-test up -d
docker compose -p meteoflow-test run --rm -T --no-deps -e APP_MODE=test producer
```

**Publication.** Le producteur utilise `acks=all` et `enable.idempotence=true`, sur le topic `meteo.measurements` (3 partitions) avec la clé `station_id`. Une publication n'est comptée qu'après son rapport de livraison (`poll` et `flush`) ; un message non confirmé est une erreur.

**Consommation et offsets.** Le groupe `KAFKA_CONSUMER_GROUP` (`meteo-consumer`) fonctionne avec `enable.auto.commit=false`, `enable.auto.offset.store=false` et `auto.offset.reset=earliest`. Chaque message est traité seul, dans l'ordre de sa partition :

1. décodage UTF-8 et validation du JSON ;
2. contrôle du schéma, de la clé, des champs et des horodatages UTC ;
3. `INSERT ... ON CONFLICT DO UPDATE` sur la clé `(station_id, observed_at, source)` dans une transaction dédiée et confirmée, sans réécrire une ligne inchangée ;
4. lecture des indicateurs dans PostgreSQL et actualisation atomique de Redis par un script Lua, dont le résultat est vérifié ;
5. commit Kafka synchrone de l'offset suivant, avec vérification du résultat.

**Doublons et reprises après panne.** La garantie est « au moins une fois » avec une persistance idempotente, et non « exactement une fois » de bout en bout. PostgreSQL, Redis et Kafka ne partagent aucune transaction distribuée : l'ordre des étapes et l'idempotence garantissent la reprise. Un message relu après une interruption entre le commit SQL, l'actualisation Redis et le commit Kafka ne crée pas de doublon. Une erreur temporaire (PostgreSQL, commit, publication d'un rejet) est réessayée `STREAM_MAX_ATTEMPTS` fois, une erreur Redis `REDIS_MAX_ATTEMPTS` fois, avec un délai croissant. Si elle persiste, le consommateur s'arrête avec le code 1 sans valider l'offset ni lire les messages suivants ; Docker le relance (`unless-stopped`) et il reprend au dernier offset validé. Au redémarrage, il reconstruit Redis avant de reprendre la lecture. Le consommateur reste actif après la fin du rejeu.

**Rejets du flux.** Un message définitivement invalide est publié dans `meteo.rejects`, jamais dans la table `rejects` du batch. Le rejet conserve le contenu original (texte UTF-8, ou base64 s'il n'est pas décodable), la clé, le motif, le topic, la partition, l'offset et la date UTC. Son identifiant stable `topic:partition:offset` sert de clé Kafka. L'offset d'origine n'est validé qu'après la confirmation du rejet ; si la publication échoue, il ne l'est pas.

**Arrêt.** SIGINT et SIGTERM déclenchent un arrêt propre. Le producteur termine le groupe en cours et vide les publications en attente ; le consommateur termine le message en cours. Les connexions Kafka, PostgreSQL et Redis sont ensuite fermées.

## Indicateurs Redis

Redis est une projection reconstruisible de PostgreSQL, qui reste la source de vérité. Aucune clé n'expire et aucune table PostgreSQL n'a été ajoutée. Toutes les clés commencent par `REDIS_KEY_PREFIX` (`meteo`).

| Clé | Type | Contenu |
|---|---|---|
| `meteo:latest:<ville>` | Hash | dernière mesure : `station_id`, `name`, `observed_at` (UTC), `observed_epoch`, `source`, `source_rank`, `temperature_c`, `humidity_pct`, `wind_speed_kmh`, `updated_at` |
| `meteo:stats:<ville>` | Hash | `measurement_count`, nombre exact de mesures de la ville |
| `meteo:ranking:temp` | Sorted Set | ville → température de sa dernière mesure |
| `meteo:stats:global` | Hash | `measurement_count` (mesures distinctes), `average_latest_temperature_c`, `temperature_station_count` |
| `meteo:meta` | Hash | `version`, `pg_identity`, `updated_at`, `rebuilt_at`, `schema_version` et unités (`°C`, `%`, `km/h`) |

**Calculs.** Une seule requête SQL lit tous les indicateurs dans un même instantané PostgreSQL. La dernière mesure d'une ville suit l'horodatage décroissant puis la priorité de `current` (rang 2) sur `archive` (rang 1). Les compteurs sont des `count(*)` exacts, jamais incrémentés. La moyenne porte sur les dernières températures disponibles des villes, arrondie à 0,01 °C. Une valeur absente n'est pas écrite : le champ manque et la ville sort du classement, sans valeur nulle fictive.

**Script Lua.** Un seul script contrôle toutes ses entrées avant la première écriture, puis met à jour les Hash, le Sorted Set et les compteurs. Aucune autre commande Redis ne s'intercale. En mise à jour, une mesure plus ancienne ne remplace pas la dernière mesure, et `archive` ne remplace pas `current` au même horodatage. Une correction de la même clé est répercutée.

**Redis vide.** Si les métadonnées Redis ont disparu, la prochaine actualisation reconstruit les cinq villes sous verrou. Sans nouveau message, lancer la reconstruction manuelle ci-dessous.

**Projection périmée.** Chaque écriture Redis a lieu sous un verrou consultatif PostgreSQL (`pg_advisory_lock`), après une lecture faite sous ce verrou. Elle porte comme version la position WAL de PostgreSQL, qui ne fait qu'augmenter. Le script refuse une mise à jour dont la version est inférieure à celle déjà stockée. Une reconstruction lancée pendant que le consommateur tourne est donc sérialisée avec lui et ne remplace pas des données plus récentes. Cette version déploie un seul consommateur métier, et seul ce cas a été testé.

**PostgreSQL restauré ou remplacé.** La projection mémorise aussi l'identifiant du cluster PostgreSQL (`pg_identity`, lu dans `pg_control_system()`). Si une mise à jour est refusée parce que la version stockée est plus récente, ou si le cluster a changé, PostgreSQL a été restauré ou remplacé : sous le même verrou, le projecteur relit tout PostgreSQL et reconstruit les seules clés `meteo:*`, sans `FLUSHALL`.

**Batch live.** Le batch live écrit dans PostgreSQL sans passer par Kafka. Après les écritures confirmées de chaque ville, il actualise Redis avec la même projection et le même verrou que le consommateur, avec des réessais bornés. Si Redis reste injoignable, les données PostgreSQL sont conservées, le batch se termine avec le code 1 et signale qu'il faut lancer la reconstruction. Le batch replay est inchangé. Aucune planification horaire n'est installée : D-23 fixe la résolution des données (horaire pour le lot, 15 minutes pour le flux) ; la collecte périodique est celle du producteur live, toutes les 15 minutes.

**Reconstruction.** Le consommateur reconstruit Redis au démarrage, avant de lire Kafka. La commande manuelle réécrit uniquement les clés `meteo:*` connues, sans `FLUSHALL`. Elle peut être lancée à tout moment : PostgreSQL et Redis doivent être joignables, et elle attend au plus 30 s le verrou.

```powershell
docker compose run --rm -T --no-deps consumer python -m src.streaming.indicators
```

**Échecs.** Si Redis échoue après la transaction PostgreSQL, l'actualisation est réessayée `REDIS_MAX_ATTEMPTS` fois (délai `REDIS_TIMEOUT_SECONDS` par commande). Ensuite, le consommateur s'arrête avec le code 1 sans valider l'offset. À son redémarrage, il reconstruit Redis depuis PostgreSQL, puis relit le message sans créer de doublon.

### Résultats historiques des étapes 06 et 07

Les contrôles des étapes 06 et 07 ont été exécutés dans des projets Compose isolés (`-p meteoflow-s06`, `-p meteoflow-s07`), sans lancer de rejeu dans l'environnement principal.

```powershell
docker compose -p meteoflow-s07 up -d --wait postgres kafka kafka-init redis
docker compose -p meteoflow-s07 run --rm -T batch
docker compose -p meteoflow-s07 run --rm -T -v "${PWD}/tests:/app/tests:ro" batch python -m pytest -p no:cacheprovider tests
docker compose -p meteoflow-s07 up -d
docker compose -p meteoflow-s07 down -v
```

| Contrôle | Résultat |
|---|---|
| Tests automatisés | 59 réussis (unitaires et intégration Kafka, PostgreSQL et Redis réels) |
| Premier rejeu | 240/240 publications confirmées en 94,0 s ; 3 600 → 3 840 mesures, 768 par ville, aucun doublon, aucun rejet, retard nul sur les 3 partitions |
| Second rejeu | 240 messages relus, 240 `unchanged`, toujours 3 840 mesures distinctes |
| Panne PostgreSQL | 5 tentatives, arrêt avec le code 1, offsets inchangés, relance Docker puis reprise jusqu'à un retard nul |
| Messages invalides | `out_of_range:humidity_pct` et `station_key_mismatch` publiés et confirmés dans `meteo.rejects`, puis offsets validés |
| Rejeu sans Internet | réseau Docker `internal`, volumes vides : batch 3 600, rejeu 240/240, 3 840 mesures |
| Cycle live réel | 5 villes collectées et confirmées ; une seconde collecte du même quart d'heure ne modifie rien |
| Arrêt propre | SIGINT sur le producteur et SIGTERM sur le consommateur : code 0, aucun message en attente |
| Initialisation Redis | 3 600 mesures, 720 par ville, 5 dernières mesures, 5 villes classées, identiques aux requêtes SQL |
| Rejeux avec Redis | premier rejeu : PostgreSQL et Redis à 3 840, 768 par ville ; second rejeu : 240 `unchanged`, toujours 3 840 |
| Panne Redis | mesure écrite dans PostgreSQL, 5 tentatives Redis, code 1, offsets non validés ; après restauration, reconstruction puis relecture sans doublon |
| Reconstruction | 13 clés `meteo:*` supprimées puis reconstruites à l'identique, autres clés intactes, aucune expiration |
| Mode test | refusé (code 2) sur le projet principal ; dans un projet isolé, 120 mesures et 5 rejets confirmés |
| Démarrage standard hors ligne | `docker compose up -d` sur un réseau sans Internet : 3 600 → 3 840 dans PostgreSQL et Redis |

## Tableau de bord

Le service `dashboard` sert l'application Streamlit sur <http://localhost:8501>. Il démarre avec `docker compose up -d` ; une fois l’image construite, il se lance aussi par `docker compose up -d dashboard`. L'interface est en français, en lecture seule : aucune action ne modifie, supprime ou rejoue des données. Elle ne charge aucune ressource Internet et fonctionne hors ligne.

| Page | Source | Contenu |
|---|---|---|
| Vue actuelle | Redis | mesures distinctes, villes suivies, moyenne des dernières températures, villes disposant de mesures ; dernière mesure de chaque ville (°C, %, km/h, source, horodatage UTC) ; classement des températures |
| Historique | PostgreSQL | filtres villes, date de début et de fin (UTC, journée de fin incluse), variable et source ; nombre de mesures, minimum, moyenne et maximum ; courbe par ville ; tableau des mesures avec unités |
| Comparaison | Redis puis PostgreSQL | A : température, humidité et vent actuels par ville, un graphique par unité, classement ; B : nombre de mesures, minimum, moyenne et maximum par ville pour une période et une source |

**Sources.** `archive — horaire` regroupe le lot et le rejeu ; `current — 15 min` la collecte live. Si les deux sont sélectionnées, elles forment des séries distinctes, signalées par un avertissement. Les statistiques portent sur les seules valeurs disponibles ; une valeur absente s'affiche « indisponible », jamais zéro.

**Actualisation.** Le bandeau d'état et les indicateurs Redis s'actualisent toutes les 2 secondes, sans recharger la page ni perdre les filtres ou la page courante. L'interrupteur de la barre latérale suspend cette actualisation ; le bouton « Actualiser maintenant » vide les caches et relit tout. Les requêtes historiques ne sont pas relancées toutes les 2 secondes : leurs résultats restent en cache 60 secondes.

**État du système.** Le bandeau indique le mode (`replay`, `live`), l'état des connexions PostgreSQL et Redis, l'heure de mise à jour des indicateurs Redis (fraîcheur technique) et l'horodatage de la mesure la plus récente (instant météorologique). En mode rejeu, un bandeau rappelle que les mesures sont historiques et rejouées en temps accéléré. L'état de Kafka n'est pas affiché, faute de vérification directe.

**Erreurs.** Si Redis est indisponible, la vue actuelle affiche une erreur et les vues PostgreSQL restent utilisables. Si PostgreSQL est indisponible, les vues Redis restent affichées et les pages PostgreSQL signalent que les résultats éventuels viennent du cache. Tant que Redis n'est pas initialisé, la vue actuelle affiche un état d'attente.

| Vue actuelle | Historique | Comparaison |
|---|---|---|
| ![Vue actuelle](docs/Resources/captures/1-vue-actuelle.png) | ![Historique](docs/Resources/captures/2-historique.png) | ![Comparaison](docs/Resources/captures/3-comparaison.png) |

Captures de la version antérieure à la dernière validation, avant le retrait des icônes de navigation. Les vues actuelles ont été contrôlées dans Chrome avec les requêtes externes bloquées. Autres captures : [affichage mobile](docs/Resources/captures/mobile.png), [panne Redis](docs/Resources/captures/panne-redis.png), [panne PostgreSQL](docs/Resources/captures/panne-postgresql.png).

### Contrôles de l'étape 08

Exécutés dans le projet isolé `-p meteoflow-s08`, sans rejeu dans l'environnement principal.

| Contrôle | Résultat |
|---|---|
| Tests automatisés | 81 réussis, 0 échec (59 existants, 2 de l'étape 07, 18 du tableau de bord dont 9 AppTest, 2 d'intégration) |
| PostgreSQL remplacé, consommateur actif | volume PostgreSQL recréé (position WAL 27 751 328 < 28 001 008 mémorisée, cluster différent) ; reconstruction forcée journalisée ; après le rejeu, Redis et SQL identiques : 3 840, 768 par ville, 6,48 °C |
| Batch live sans Kafka | 24 mesures de Paris supprimées puis rechargées depuis Open-Meteo ; version Redis 28 159 504 → 28 168 448, `updated_at` à l'heure du batch, Paris à 768 dans Redis et PostgreSQL |
| Chargement initial hors ligne | réseau Docker `internal`, volumes vides : 3 600 mesures, 5 villes sur 5, 4,56 °C dans l'interface |
| Évolution pendant le rejeu | 3 610 → 3 750 mesures en 56 s sur la même page, sans rechargement |
| Fin du rejeu | 3 840 mesures dans PostgreSQL, Redis et l'interface ; 768 par ville ; moyenne 6,48 °C |
| Second rejeu | toujours 3 840 lignes, 3 840 clés distinctes |
| Ressources réseau | aucune requête du navigateur hors du serveur Streamlit, aucune requête en échec |
| Pannes réelles | Redis arrêté : erreur sur la vue actuelle, historique intact ; PostgreSQL arrêté : vue actuelle intacte, avertissement sur l'historique ; rétablissement automatique |
| Publication du port | `127.0.0.1:8501` uniquement ; `/_stcore/health` répond `ok` |

### Contrôles de l'étape 09

Ces contrôles ont été exécutés avec les scripts de `scripts/demo/`, sur le projet `meteoflow-demo`. L'environnement principal n'a pas changé : 3 600 mesures, Redis vide, topics vides, mêmes volumes et mêmes conteneurs.

| Contrôle | Résultat |
|---|---|
| Tests automatisés | 98 réussis, 0 échec (81 existants, 17 pour le vérificateur et le relais) |
| Démonstrations complètes | deux cycles depuis des volumes neufs (ports 8501 puis 8502) : démarrage en 14-15 s, 3 600 mesures observées dans le navigateur au premier affichage, rejeu 240/240 en 94,0 s, `verify.ps1` conforme sur 26 contrôles, 3 840 mesures, 768 par ville, 6,48 °C |
| Isolement | aucune connexion sortante depuis le consommateur, le tableau de bord ni le relais ; aucune requête du navigateur hors du tableau de bord |
| Vérification anticipée | code 3, « EN COURS », à 3 620 mesures |
| Image manquante, port occupé, manifeste modifié (copie temporaire) | refus explicites, code 1, aucun conteneur créé |
| Réinitialisation refusée | code 2, conteneurs, volumes et données conservés |
| Protection | scripts modifiés pour viser `meteoflow` : refus ; un conteneur leurre étiqueté `meteoflow-demo` mais non créé par Compose est conservé |
| Actualisation manuelle | après suppression contrôlée de 5 mesures, l'historique affiche encore 3 840 (cache), puis 3 835 après « Actualiser maintenant » |

## Répartition du travail

Travail individuel — GHABI Malek

## Utilisation de l’intelligence artificielle

Un assistant IA a aidé à structurer et rédiger le cadrage et à repérer les informations dans la documentation officielle d’Open-Meteo. Des assistants de programmation (Codex, puis Claude Code à partir de l’étape 06) ont participé à l’écriture du code, des tests et de la documentation, et ont aidé à diagnostiquer les erreurs, à exécuter les contrôles et à préparer la livraison Git. Les choix validés par l’auteur sont consignés dans le registre. La validation des livrables et des choix de conception relève de l’auteur.
