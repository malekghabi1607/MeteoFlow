# Rapport de validation technique — MeteoFlow

> Les sections 1 à 9 retracent les essais sur `8385981`. Les [résultats de livraison](#10-validation-de-la-livraison) portent sur les corrections apportées après `2b08c3a`.

Audit final de l'étape 10 (décisions D-75 à D-82), réalisé le 14 décembre 2026. Ce rapport présente des constats techniques, avec leurs preuves. Il ne contient aucune note, et l'évaluation reste celle de l'enseignant.

## 1. Version auditée et environnement

| Élément | Valeur |
|---|---|
| Version validée | commit `8385981` de `main` (code, configuration et tests), cloné depuis GitHub |
| Commits de l'étape 10 | `ca6de97` (Cadrage du README, `figures.py`), `8385981` (relais), puis le commit de ce rapport, qui ne modifie que de la documentation |
| Référentiel | sujet officiel `sujet_projet_final V3.pdf`, 4 pages, SHA-256 `4714d587e64272eda5a4fb368ec0ca959a92471a7dda125f8fb9827f6dda9991` ; guide `Guide_Projet_Final_M1_IASI.pdf`. Ces deux documents de l'enseignant ne sont pas versionnés |
| Hôte | Windows 11 Pro, Docker 29.8.0, Docker Compose 5.5.1 (Docker Desktop) |
| Images | `python:3.12.12-slim-bookworm`, `postgres:16-alpine`, `apache/kafka:3.9.0` (KRaft), `redis:7.4-alpine` |
| Python | 3.12.12 ; streamlit 1.68.0, pandas 3.1.2, psycopg 3.3.10, redis 8.2.0, confluent-kafka 2.16.2, pytest 9.2.0 |

## 2. Méthode

- Lecture intégrale du sujet et du guide, puis extraction de chaque exigence avec sa page.
- Validation depuis un **nouveau clone** du dépôt GitHub, dans un dossier temporaire, sans réutiliser de `.env`, de données brutes, de fichiers ignorés ni de volumes existants. Le `.env` a été créé depuis `.env.example`, comme l'indique le README, avec un mot de passe de test aléatoire non publié.
- **Image de validation distincte** `meteoflow-python-validation`, construite sans cache par un fichier de surcharge externe au dépôt qui ne change que le nom de l'image. L'image `meteoflow-python` du projet principal n'a pas été remplacée (identifiant inchangé avant et après l'audit).
- Projets Docker isolés (`meteoflow-val`, `meteoflow-val-tests`, `meteoflow-val-live`, `meteoflow-val-relay`, `meteoflow-demo`), ports locaux libres (8510 à 8512). L'environnement principal `meteoflow` n'a été ni arrêté ni modifié.
- Contrôles visuels par un navigateur Chromium sans interface (Playwright), sur le réseau du projet.
- Après les corrections, la validation complète a été refaite sur la version poussée `8385981`.

Niveaux d'anomalie : **bloquante** (empêche le rendu ou le fonctionnement), **majeure** (exigence du sujet non satisfaite), **mineure** (défaut sans effet sur les exigences), **observation** (point à connaître, sans correction nécessaire).

## 3. Matrice de conformité au sujet

Statuts : conforme, partiellement conforme, non conforme, non vérifié.

### 3.1 Exigences techniques obligatoires

| Réf. (page) | Exigence du sujet | Implémentation | Preuve | Résultat observé | Statut |
|---|---|---|---|---|---|
| §1 (p. 1) | Pipeline : API, lots, Kafka, PostgreSQL et Redis, Streamlit | services `batch`, `producer`, `consumer`, `dashboard` | `docker-compose.yml` ; nouveau clone | chaîne complète de bout en bout | Conforme |
| §1, §3.5 (p. 1, 3) | Un seul `docker compose up` lance tout | dépendances et contrôles de santé Compose | nouveau clone : `docker compose up -d --build` | code 0 en 16 s ; Kafka, PostgreSQL, Redis, batch, producteur, consommateur et Streamlit démarrés | Conforme |
| §2 (p. 1) | API gratuite et documentée | Open-Meteo, sans clé | README, Cadrage | choix par défaut du sujet | Conforme |
| §2 (p. 1) | Collecte périodique, fréquence réelle documentée dans le README | producteur live toutes les 900 s | README, Cadrage ; `src/streaming/producer.py` | cycle live réel : 5 villes confirmées ; second cycle du même quart d'heure : 5 `unchanged` | Conforme |
| §2 (p. 1) | Historique interrogeable | API Archive | `src/batch/` | 30 jours chargés | Conforme |
| §2 (p. 1) | Aucune donnée personnelle | données météo de 5 villes | `sql/init.sql` | aucune donnée personnelle stockée | Conforme |
| §3.1 (p. 2) | Section « Cadrage » du README : API, URL, mesures, fréquence, limites de débit | section complétée pendant l'audit | README, Cadrage | tous les éléments présents dans le README | Conforme après correction (A-01) |
| §3.1 (p. 2) | Clé naturelle | `(station_id, observed_at, source)` | README ; `measurements_pk` | doublons absorbés (voir §3.2 et §3.3) | Conforme après correction (A-01) |
| §3.1 (p. 2) | `CREATE TABLE` avec clés primaires et contraintes ; choix Redis | `sql/init.sql` reproduit dans le README ; Hash et Sorted Set | `test_postgres_schema_and_constraints`, `test_redis_isolated_structures` | schéma et structures documentés et testés | Conforme après correction (A-01) |
| §3.1 (p. 2) | Clé Kafka justifiée en une phrase | `station_id` : ordre par ville | README, Cadrage | 3 partitions, ordre par ville | Conforme après correction (A-01) |
| §3.2 (p. 2) | Historique d'au moins 30 jours, conservé tel quel en JSONL | 12 nov. au 11 déc. 2026 ; réponses brutes en JSONL | `data/replay/manifest.json` (SHA-256) ; volume `raw_data` | 3 600 mesures, 720 par ville | Conforme |
| §3.2 (p. 2) | Nettoyage : types, unités, UTC ISO 8601, valeurs manquantes, doublons | `src/common/validation.py`, `models.py` | `test_normalization_and_jsonl`, `test_missing_values`, `test_utc_and_event_roundtrip`, `test_http_retry_and_units` | réussis | Conforme |
| §3.2 (p. 2) | `INSERT … ON CONFLICT` idempotent et incrémental | upsert, reprise au dernier horodatage et comblement des trous | `test_upsert_and_gap_recovery` ; batch lancé deux fois | 3 600 `inserted`, puis 3 600 `unchanged` | Conforme |
| §3.2 (p. 2) | Données invalides dans une table de rejets, avec la raison | table `rejects` (motif, contenu brut, empreinte) | `test_invalid_batch_measurement_recorded_with_raw_payload_and_reason` | réussi | Conforme |
| §3.3 (p. 2) | Producteur à intervalle régulier, délai maximal, réessais sur 429 et 5xx | délais HTTP de 5 et 20 s ; nombre de réessais borné ; attente croissante | `test_http_retry_and_units`, `test_http_permanent_and_exhausted`, `test_live_cycle_with_simulated_http` | réussis ; cycle live réel conforme | Conforme |
| §3.3 (p. 2) | Publication de chaque mesure avec une clé | clé `station_id`, `acks=all`, idempotence | `test_event_keeps_key_source_and_timestamps` | offsets 96/96/48 sur les 3 partitions | Conforme |
| §3.3 (p. 2) | Consommateur idempotent, offset validé après l'écriture | commit manuel après PostgreSQL et Redis | `test_offset_committed_only_after_sql_transaction`, `test_postgres_outage_stops_without_commit` ; panne réelle | PostgreSQL arrêté : 5 tentatives, code 1, offset non validé (retard 1) ; après redémarrage, message relu `unchanged`, retard 0, 3 840 lignes | Conforme |
| §3.3 (p. 2) | Indicateurs Redis idempotents, recalculables depuis PostgreSQL | script Lua atomique, reconstruction | `test_rebuild_matches_independent_sql_without_expiration`, `test_lua_ordering_rules` | Redis identique au SQL : 3 840, 768 par ville, 6,48 °C | Conforme |
| §3.3 (p. 2) | Le README explique les doublons et les reprises après panne | paragraphe « Doublons et reprises après panne » | README, Traitement en flux | présent | Conforme |
| §3.3 (p. 2) | Messages invalides vers un topic de rejets, sans arrêter le consommateur | `meteo.rejects` | `test_invalid_message_rejected_and_confirmed_before_commit` ; injection réelle | `invalid_json`, `out_of_range:humidity_pct` et `invalid_timestamp:produced_at` confirmés ; consommateur actif, 0 redémarrage | Conforme |
| §3.3 (p. 2) | Mode simulation ou rejeu sans réseau, utilisé pour la correction | `APP_MODE=replay` par défaut ; démonstration `meteoflow-demo` | `verify.ps1` | réseau interne, aucune connexion sortante, 26 contrôles réussis | Conforme |
| §3.4 (p. 3) | Vue historique (graphique sur une période choisie), lue dans PostgreSQL | page « Historique » | `test_history_and_comparison_match_independent_sql` ; navigateur | 3 840 mesures, courbes, minimum, moyenne et maximum | Conforme |
| §3.4 (p. 3) | Valeurs du moment et indicateurs, lus dans Redis | page « Vue actuelle » | `test_read_current_matches_projection` ; navigateur | 3 840 mesures, 5/5 villes, 6,48 °C ; aucune requête externe | Conforme |
| §3.5 (p. 3) | `.env.example` documente les variables ; le vrai `.env` n'est jamais dans le dépôt | `.env.example`, `.gitignore`, `.dockerignore` | analyse de tout l'historique Git | seul `.env.example` a été versionné | Conforme |
| §3.5 (p. 3) | Le README explique en moins d'une page comment lancer le projet de zéro | section « Démarrer MeteoFlow » (3 étapes) | nouveau clone : README seul | procédure suivie sans autre information | Conforme |
| §4 (p. 3) | Aucun secret dans le dépôt ni dans l'historique | variables d'environnement | §5 de ce rapport | aucun secret | Conforme |
| §4 (p. 3) | Usage de l'IA déclaré dans le README | section « Utilisation de l'intelligence artificielle » | README | Codex et Claude Code déclarés | Conforme |
| §4 (p. 3) | Section « Répartition du travail » | section présente | README | « Travail individuel — GHABI Malek » | Conforme |

### 3.2 Exigences administratives et calendrier

| Réf. (page) | Exigence | Situation constatée | Statut |
|---|---|---|---|
| En-tête, §1, §4 (p. 1, 3) | Travail en binôme ; les deux membres contribuent ; commits des deux membres | travail individuel ; tous les commits sont de GHABI Malek. Aucune autorisation n'est documentée dans le dépôt | Non conforme |
| §4 (p. 3), jalon du 3 déc. | Dépôt GitHub **privé** | dépôt public, par choix de l'auteur ; visibilité non modifiée pendant l'audit | Non conforme |
| §4 (p. 3), jalon du 3 déc. | Enseignant invité | non vérifiable depuis le dépôt | Non vérifié |
| §4 (p. 3), jalon du 3 déc. | Binôme et API déclarés, Cadrage rédigé à cette date | déclaration non vérifiable ; le Cadrage du README n'est complet que depuis `ca6de97` | Non vérifié |
| §4 (p. 3), jalon du 8 déc. | Lots fonctionnels à cette date | fonctionnels aujourd'hui ; la date de livraison n'a pas été vérifiée | Non vérifié |
| §4, §6 (p. 3, 4) | Étiquette `v1.0` poussée avant le 15 déc. à 23 h 59 | absente à la date de l'audit, prévue à l'étape 12 | Non conforme (à faire) |
| §4 (p. 3) | Rendu dans les délais (−2 points par jour commencé) | dépend de la date de pose de `v1.0` | Non vérifié |

### 3.3 Liste de vérification du sujet (§6, p. 4)

| Point | Résultat |
|---|---|
| Un clone neuf et `docker compose up` fonctionnent | oui (version `8385981`) |
| L'historique se recharge sans doublon | oui : 3 600 `unchanged` à la relance |
| Le mode simulation alimente le flux sans réseau | oui : réseau interne, 240/240 en 94,0 s |
| Un message invalide arrive dans le topic de rejets | oui : 3 motifs confirmés |
| Le tableau de bord affiche les deux vues | oui : trois pages |
| Aucun `.env` ni mot de passe dans le dépôt | oui, historique compris |
| Répartition du travail dans le README | oui (travail individuel) |
| L'étiquette `v1.0` est poussée | non : étape 12 |

### 3.4 Barème (§5, p. 4) et bonus

Cette correspondance indique où trouver les preuves. Elle n'attribue aucun point.

| Partie (points) | Éléments couverts | Écart |
|---|---|---|
| Cadrage et modélisation (3) | Cadrage du README, `sql/init.sql`, Redis, clé Kafka | Cadrage du README complété pendant l'audit (A-01) |
| Traitement par lots (4) | couche brute, nettoyage, idempotence, incrémental, rejets | aucun |
| Flux (4) | producteur robuste, clé, consommateur idempotent, validation après écriture, topic de rejets | aucun |
| Restitution (3) | trois vues, PostgreSQL et Redis | aucun |
| Reproductibilité (2) | `docker compose up`, `.env.example`, rejeu | aucun |
| Qualité du code (2) | §6 de ce rapport | anomalies mineures corrigées (A-02 à A-04) |
| README et dépôt (2) | instructions, répartition, aucun secret | commits d'un seul membre ; dépôt public (§3.2) |
| Bonus (jusqu'à +2) | tests pytest : 102 | l'attribution relève de l'enseignant. Orchestration, FastAPI, alertes et deuxième API sont hors périmètre (cadrage) |

**Bilan de la matrice** (35 lignes : 28 techniques et 7 administratives ; la liste de vérification n'est pas comptée) :

| Statut | Nombre |
|---|---|
| Conforme (dont 4 après correction) | 28 |
| Partiellement conforme | 0 |
| Non conforme (3 écarts administratifs, dont `v1.0` à faire) | 3 |
| Non vérifié (calendrier et accès de l'enseignant) | 4 |

## 4. Tests et contrôles

### 4.1 Tests automatisés

`docker compose -p meteoflow-val-tests run --rm -T --no-deps -v "<clone>/tests:/app/tests:ro" batch python -m pytest -q -p no:cacheprovider tests`

Code de sortie 0 : **102 réussis**, 0 échec, en 14 s, sur les services réels PostgreSQL, Kafka et Redis du projet isolé.

| Fichier | Tests |
|---|---|
| `tests/unit/test_streaming.py` | 27 |
| `tests/unit/test_demo.py` | 21 (dont 4 ajoutés : détection des routes IPv4 et IPv6) |
| `tests/unit/test_dashboard.py` | 18 |
| `tests/unit/test_common.py` | 15 |
| `tests/unit/test_batch.py` | 3 |
| `tests/integration/test_redis_projection.py` | 7 |
| `tests/integration/test_batch_storage.py`, `test_infrastructure.py`, `test_streaming_pipeline.py` | 3 chacun |
| `tests/integration/test_dashboard_data.py` | 2 |

Seuls les 4 tests du correctif A-03 ont été ajoutés.

### 4.2 Contrôles fonctionnels depuis des volumes neufs

| Contrôle | Commande | Code | Résultat |
|---|---|---|---|
| Configuration | `docker compose config --quiet` | 0 | valide |
| Construction sans cache | `docker compose build --no-cache` | 0 | 52 s ; 42 paquets, identiques à l'image principale |
| Démarrage standard | `docker compose up -d --build` | 0 | 16 s ; tableau de bord sain sur `127.0.0.1:8510` |
| Batch | service `batch` | 0 | 3 600 mesures, 720 par ville, 0 rejet |
| Premier rejeu | service `producer` | 0 | `completed`, 240/240 en 94,0 s ; 3 840 mesures, 768 par ville, 3 840 clés distinctes, retard Kafka nul sur les 3 partitions |
| Redis et SQL | comparaison indépendante | 0 | compteurs, dernières mesures, classement et moyenne identiques (6,48 °C) ; 13 clés sans expiration |
| Interface | navigateur, 3 pages | 0 | Vue actuelle : 3 840, 5/5, 6,48 °C ; Historique : 3 840 mesures ; Comparaison : 5 graphiques ; aucune requête externe ni en échec |
| Second rejeu | `docker compose up -d producer` | 0 | 240 `unchanged`, 480 offsets validés, toujours 3 840 |
| Rechargement du batch | batch exécuté deux fois sur une base vidée | 0 | 3 600 `inserted`, puis 3 600 `unchanged` |
| Messages invalides | injection dans `meteo.measurements` | — | 3 rejets confirmés, consommateur actif |
| Panne PostgreSQL | arrêt de PostgreSQL pendant la consommation | 1, puis relance | offset non validé, reprise sans doublon (§3.1) |
| Collecte live réelle | `producer --once` en mode `live` (deux fois) | 0 | 5 villes confirmées, puis 5 `unchanged` |

### 4.3 Démonstration hors ligne depuis le clone

| Script | Code | Résultat |
|---|---|---|
| `prepare.ps1 -Port 8511 -SkipImages` | 0 | 3 s ; images, configuration, port et manifeste contrôlés |
| `start.ps1 -Port 8511` | 0 | tableau de bord prêt en 15 s |
| `verify.ps1 -NoWait` pendant le rejeu | 3 | « EN COURS » |
| `verify.ps1` | 0 | 91-92 s ; **26 contrôles réussis**, « CONFORME » |
| navigateur via le relais | — | 3 600, puis 3 840 sans rechargement ; aucune requête externe |
| `stop.ps1` | 0 | 7 s |
| `reset.ps1 -Confirmation non` | 2 | refus ; 4 volumes conservés |
| `reset.ps1 -Confirmation meteoflow-demo` | 0 | 15 ressources supprimées ; un conteneur leurre étiqueté `meteoflow-demo` mais non créé par Compose est conservé ; projet principal inchangé |

`-SkipImages` évite de reconstruire `meteoflow-python` à partir du clone. Pour le relais corrigé, la pile a été lancée avec la commande équivalente à `start.ps1`, l'image de validation étant indiquée en surcharge. Résultat : `verify.ps1` réussit ses 26 contrôles.

## 5. Sécurité

| Contrôle | Méthode | Résultat |
|---|---|---|
| Secrets dans l'historique | analyse des 21 commits de toutes les branches (lignes ajoutées) : mots de passe, jetons GitHub, AWS et Slack, clés privées, `sk-` | aucun secret. Une seule correspondance : l'appel de code `postgres_password=_env("POSTGRES_PASSWORD", "")`, sans valeur |
| Mot de passe local | recherche de la valeur du `.env` local dans tout l'historique, sans l'afficher | 0 occurrence |
| Fichiers sensibles versionnés | noms `.env*`, `*.key`, `*.pem`, `*.log`, `*.dump`, `*.bak`, `*.zip`, `secrets` | seul `.env.example` (variables vides) |
| Données personnelles et chemins locaux | adresse électronique, `C:\Users`, `/c/Users` dans l'historique | aucun ; un chemin d'un autre environnement dans `figures.py` (A-02, corrigé) |
| Exclusions | `.gitignore`, `.dockerignore` | `.env`, données brutes, secrets, caches, `docs` et `tests` exclus de l'image |
| Utilisateurs des conteneurs | `Dockerfile` | services Python sous l'utilisateur `meteoflow` (uid 999), pas en root |
| Ports | `docker ps` | projet standard : `127.0.0.1:8510` (tableau de bord) seulement ; démonstration : `127.0.0.1:8511` (relais) seulement ; aucun port d'infrastructure publié |
| SQL | recherche de requêtes construites par chaînes | aucune ; l'identifiant de colonne dynamique passe par une liste blanche et `sql.Identifier` |
| Relais : destination | code et essais | destination fixe `dashboard:8501` ; requête absolue vers un autre site : 404 de Streamlit ; `CONNECT` : 404, aucun tunnel ; en-tête `Host` ignoré |
| Relais : privilèges | `/proc/1/status` | uid et gid 999, aucun groupe ; CapPrm et CapEff nuls ; `NoNewPrivs: 1` après correction (A-03) ; `su` et `newgrp` échouent sous l'uid 999 |
| Relais : routes | `/proc/net/route`, `/proc/net/ipv6_route` | aucune route par défaut IPv4 ; routes IPv6 limitées à la boucle locale ; IPv6 désactivé sur les réseaux ; refus de démarrer s'il reste une route par défaut IPv4 ou IPv6 (A-04) |
| Relais : Internet | connexions TCP vers une adresse IPv4, une adresse IPv6 et `archive-api.open-meteo.com` | `Network is unreachable` pour les trois |
| `reset.ps1` | refus, confirmation, leurre | voir §4.3 ; projet principal comparé avant et après |
| Projet principal | relevé avant et après l'audit | identique : 3 600 mesures, Redis vide, topics vides, 4 volumes et 4 conteneurs d'origine, image `meteoflow-python` inchangée |

## 6. Qualité du code

| Contrôle | Méthode | Résultat |
|---|---|---|
| Imports inutilisés | analyse AST des 45 fichiers Python (pyflakes et ruff ne sont pas installés) | aucun |
| Code mort, marqueurs, débogage | recherche de `TODO`, `FIXME`, `breakpoint`, `pdb` | aucun |
| Fichiers temporaires versionnés | `git ls-files` | aucun |
| Délais et réessais | configuration et tests | HTTP, Kafka, PostgreSQL et Redis bornés (`*_MAX_ATTEMPTS`, `*_TIMEOUT*`) |
| Fermeture des connexions | arrêt propre (étape 06) et code | connexions Kafka, PostgreSQL et Redis fermées à l'arrêt |
| Dépendances | `requirements.txt` et images | versions fixées ; image principale et image du clone identiques (42 paquets) |
| Chemins absolus | recherche dans le dépôt | un chemin non portable dans `docs/Resources/figures.py` (A-02, corrigé) |

## 7. Anomalies et corrections

| N° | Niveau | Constat | Correction | Vérification |
|---|---|---|---|---|
| A-01 | Majeure | La section « Cadrage » du README ne contenait que des liens vers les PDF. Le sujet (§3.1, p. 2) exige dans le README l'API, l'URL, les mesures, la fréquence, les limites de débit, la clé naturelle, le schéma `CREATE TABLE`, les structures Redis et la clé Kafka justifiée | section complétée à partir de `sql/init.sql` et du document 01. La mention du sujet « attendu dans `docs/` » est remplacée par un renvoi à ce rapport (commit `ca6de97`) | relecture ; affirmations confrontées au code (`open_meteo.py`, `init-kafka.sh`) |
| A-02 | Mineure | `docs/Resources/figures.py` écrivait dans `/home/claude/…` et `/tmp/tx/`, chemins d'un autre environnement : le script échouait ailleurs | écriture à côté du script, en UTF-8 (commit `ca6de97`) | les 7 SVG régénérés sont identiques octet pour octet aux fichiers versionnés |
| A-03 | Mineure | Le relais `access` conservait NET_ADMIN, SETUID et SETGID dans son ensemble limitant, avec `NoNewPrivs: 0`, et l'image contient 11 programmes setuid. Un programme setuid compromis aurait pu rendre NET_ADMIN au relais, donc la possibilité de recréer une route. Aucune exploitation n'a été démontrée | `security_opt: no-new-privileges:true` (commit `8385981`) | `NoNewPrivs: 1`, capacités nulles, `su` refusé ; 26 contrôles de démonstration réussis |
| A-04 | Mineure | Le relais ne contrôlait que les routes IPv4. Sur un Docker qui active l'IPv6, une route IPv6 par défaut lui aurait échappé | refus de démarrer en présence d'une route IPv6 par défaut hors boucle locale (commit `8385981`) | 4 tests unitaires ; relais démarré normalement sur Docker Desktop |
| O-01 | Observation | Le clone Windows extrait `requirements.txt` et les `.ps1` en CRLF, conformément à `.gitattributes` ; la copie de travail de l'auteur est en LF | aucune | contenu identique hors fins de ligne ; scripts et installation validés depuis le clone |
| O-02 | Observation | `src/batch/__main__.py` commence par une marque d'ordre UTF-8 (BOM) | aucune : Python l'accepte | tests réussis |
| O-03 | Observation | Le résolveur DNS de Docker répond au relais, qui reste joignable par le réseau d'accès. Aucune connexion vers Internet n'est possible | aucune | §5 |
| O-04 | Observation | Les scripts de démonstration construisent et utilisent le nom d'image fixe `meteoflow-python` | aucune | sans effet pour l'utilisateur ; la validation a utilisé une image distincte |

Aucune anomalie **bloquante**. La seule anomalie **majeure**, A-01, est corrigée.

## 8. Écarts universitaires et limites

- **Travail individuel** : le sujet demande un binôme et des commits des deux membres. Ce dépôt n'en contient qu'un, et aucune autorisation de travail individuel n'y est documentée. Écart à régulariser, le cas échéant, auprès de l'enseignant.
- **Dépôt public** : le sujet demande un dépôt privé avec l'enseignant invité. La visibilité est un choix de l'auteur et n'a pas été modifiée. L'accès de l'enseignant n'a pas été vérifié.
- **Jalons du 3 et du 8 décembre** : non vérifiés. Le sujet précise qu'ils ne sont pas notés.
- **Étiquette `v1.0`** : absente à la date de l'audit. Elle doit être poussée avant le 15 décembre 2026 à 23 h 59 (étape 12).
- **Limites techniques** :
  - garantie « au moins une fois » avec une écriture idempotente, et non « exactement une fois » de bout en bout ;
  - un seul consommateur métier déployé et testé ;
  - aucune planification horaire du batch live ;
  - la validation visuelle repose sur un navigateur sans interface, et non sur une revue humaine.

## 9. Conclusion technique

À la version `8385981`, MeteoFlow satisfait toutes les exigences techniques obligatoires du sujet. Un nouveau clone démarre avec la commande standard. Les résultats attendus sont reproduits depuis des volumes neufs : 3 600, puis 3 840 mesures, 768 par ville, Redis identique à PostgreSQL, 6,48 °C, aucun doublon, aucun rejet, retard nul. Les 102 tests réussissent et aucun secret n'a été publié. Aucune anomalie bloquante ne subsiste.

Le projet est **techniquement prêt pour le rendu**, sous deux réserves :
- l'étiquette `v1.0`, à poser à l'étape 12 ;
- les écarts administratifs du §8 (binôme, dépôt public, accès de l'enseignant), qui ne relèvent pas du code.

## 10. Validation de la livraison

Les essais du 14 décembre 2026 ont été effectués sur macOS arm64 avec Docker Desktop, Docker 28.5.1, Compose 2.40.2-desktop.1 et PowerShell 7.7.1. Trois projets isolés ont servi au démarrage standard, aux tests et à la démonstration. Dans les copies de contrôle, les noms de projet et d’image et les ports ont été réservés à ces essais. Les volumes étaient neufs, le cache de construction disponible.

| Vérification après nettoyage | Résultat |
|---|---|
| Démarrage | `docker compose up -d --build` puis `docker compose up -d --no-build` réussis. Le diagnostic trouve cinq stations, deux topics et une réponse Redis au PING. |
| Tests | **109 réussis en 13,36 s**, dont 89 unitaires et 20 d’intégration. Les 102 tests de départ ont été conservés. |
| Historique et rejeu | Deux SHA-256 conformes au [manifeste](../data/replay/manifest.json). Après 3 600 insertions initiales, 240 publications confirmées en 94 s, 3 840 mesures en base, aucun rejet et retard Kafka nul. |
| [Démonstration](DEMONSTRATION.md) | `prepare.ps1`, `start.ps1`, puis **26 contrôles réussis en 100 s** avec `verify.ps1`. Ces contrôles s’ajoutent aux tests pytest. |
| Chrome | Vue actuelle, Historique et Comparaison sans exception Streamlit ni requête externe. Cinq villes, moyenne des dernières températures de 6,48 °C, plage historique de −3,5 à 16,3 °C. |
| Documentation | Trois passes XeLaTeX depuis `docs/Documents`. Même pagination que les cinq PDF livrés (7, 5, 10, 8 et 10 pages). La police de remplacement sur Mac modifie certaines coupures de ligne. |

### Corrections vérifiées

- Le lot conserve la première observation valide et distingue les rejets par station. Le consommateur traite aussi les messages JSON trop imbriqués. Le producteur borne son attente quand la file Kafka est pleine.
- La projection Redis récupère les métadonnées manquantes. Les tests qui modifient des données refusent le projet principal.
- La démonstration contrôle les offsets Kafka et distingue une absence de route réseau d’une erreur de commande. Le tableau de bord suit l’intervalle configuré et ne charge plus d’icônes externes.
- Quatre constructions concurrentes pouvaient exporter la même image et échouer avec `image already exists`. Désormais seul `batch` construit l’image commune. Vérifier avec `docker compose --profile diagnostic build --print` que la seule cible est `batch`.

### Reproduire les tests

Dans un clone de test avec son propre fichier `.env`, utiliser un nom de projet inédit et ne pas démarrer le producteur pendant les tests. La commande de construction utilise l’étiquette locale partagée `meteoflow-python`.

```sh
docker compose -p meteoflow-validation build batch
docker compose -p meteoflow-validation up -d --wait postgres kafka kafka-init redis
docker compose -p meteoflow-validation run --rm --no-deps -T batch
docker compose -p meteoflow-validation run --rm --no-deps -T -v "${PWD}/tests:/app/tests:ro" batch python -m pytest -p no:cacheprovider -q tests
docker compose -p meteoflow-validation stop
```

Les sept dépendances directes sont fixées dans [requirements.txt](../requirements.txt). L’image testée comprend 43 distributions Python, pip inclus. Les dépendances transitives et les étiquettes Docker peuvent évoluer. L’environnement observé utilise Python 3.12.12, Kafka 3.9.0, Redis 7.4.12 et PostgreSQL 16.13. Pour comparer une nouvelle installation, relever `docker run --rm meteoflow-python python -m pip freeze --all` et les empreintes des images avec `docker image inspect`.

La validation native sous Windows reste ouverte, notamment pour Windows PowerShell 5.1, Docker Desktop, les montages de chemins, les sondes réseau, les accents et `docs/Compiler.bat`. Les questions administratives du §8 restent distinctes de ces résultats techniques. Aucun tag de livraison n’a été créé à cette étape.
