# MeteoFlow

MeteoFlow compare la température, l’humidité et le vent à Paris, Lille, Lyon, Annecy et Genève. Le tableau de bord Streamlit permet de consulter les dernières mesures et d’explorer leur historique.

**GHABI Malek** · Master 1 IASI · Bases de données relationnelles et NoSQL · 2026–2027

## Démarrer MeteoFlow

Docker Desktop doit être lancé. La première installation nécessite Internet.

1. À la racine du clone, copier `.env.example` dans `.env` avec `Copy-Item .env.example .env` sous PowerShell ou `cp .env.example .env` sous macOS.
2. Dans `.env`, renseigner `POSTGRES_PASSWORD` avec un mot de passe local.
3. Exécuter `docker compose up -d --build`, puis ouvrir **<http://localhost:8501>**.

Par défaut, MeteoFlow charge **3 600 mesures** sur 30 jours, puis rejoue les deux derniers jours à raison d’une heure toutes les deux secondes. Sur un premier lancement, le compteur atteint **3 840 mesures** en environ 94 secondes de rejeu.

Pour arrêter les services sans effacer les données, exécuter `docker compose stop`. Pour les relancer, utiliser `docker compose up -d`.

[Guide de démonstration hors ligne](docs/DEMONSTRATION.md) · [Jeu de données et empreintes](data/replay/manifest.json)

## Tableau de bord

| Vue actuelle | Historique | Comparaison |
|---|---|---|
| ![Vue actuelle](docs/Resources/captures/1-vue-actuelle.png) | ![Historique](docs/Resources/captures/2-historique.png) | ![Comparaison](docs/Resources/captures/3-comparaison.png) |

Les captures précèdent le retrait des icônes de navigation. Voir aussi la [vue mobile](docs/Resources/captures/mobile.png) et l’affichage en cas de panne de [Redis](docs/Resources/captures/panne-redis.png) ou de [PostgreSQL](docs/Resources/captures/panne-postgresql.png).

## Cadrage

Les données proviennent d’[Open-Meteo](https://open-meteo.com/en/docs) sous licence [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). Les mesures sont horodatées en UTC et couvrent la température à 2 m (°C), l’humidité relative à 2 m (%) et le vent à 10 m (km/h).

| Source | URL | Fréquence |
|---|---|---|
| Historique | `https://archive-api.open-meteo.com/v1/archive` | Une mesure par heure et par ville |
| Temps réel (`APP_MODE=live`) | `https://api.open-meteo.com/v1/forecast` | Un appel par ville toutes les 15 minutes |

Les modèles météo sont actualisés toutes les 1 à 6 heures. Deux appels peuvent donc renvoyer les mêmes valeurs. La collecte en direct effectue 480 requêtes par jour hors réessais. L’[offre gratuite](https://open-meteo.com/en/pricing) autorise 600 appels par minute, 5 000 par heure, 10 000 par jour et 300 000 par mois. Une requête volumineuse peut compter pour plusieurs appels.

- **PostgreSQL** conserve l’historique. La clé naturelle `(station_id, observed_at, source)` distingue les relevés historiques et les conditions actuelles au même instant.
- **Kafka** utilise `station_id` comme clé pour conserver l’ordre de publication des mesures de chaque ville dans une même partition.
- **Redis** stocke les dernières mesures, les statistiques et les métadonnées dans des Hash. Un Sorted Set classe les villes par température.

<details>
<summary>Schéma PostgreSQL — tables, clés et contraintes</summary>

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

[Voir le script d’initialisation](sql/init.sql)

</details>

## Traitement en flux

**Doublons et reprises après panne.** Le consommateur écrit la mesure dans PostgreSQL, actualise Redis, puis valide la position de lecture dans Kafka. Si une panne interrompt cette séquence, le message peut être relu. La clé naturelle empêche les doublons et les compteurs Redis sont recalculés depuis PostgreSQL. Les messages invalides sont envoyés dans `meteo.rejects`.

## Documentation et tests

Les [résultats de validation](docs/VALIDATION.md) détaillent les **109 tests pytest** et les **26 contrôles de démonstration** réussis sur macOS. La validation Windows reste à effectuer.

[Cadrage](docs/PDF/01-Cadrage.pdf) · [Décisions](docs/PDF/02-Decisions.pdf) · [Conception](docs/PDF/03-Conception.pdf) · [Architecture](docs/PDF/04-Architecture.pdf) · [Modèle de données](docs/PDF/05-Modele-Donnees.pdf)

## Répartition du travail

GHABI Malek a réalisé ce projet individuellement, de la conception à la validation.

## Utilisation de l’intelligence artificielle

Un assistant IA a aidé à étudier la documentation d’Open-Meteo et à rédiger le cadrage. Codex et Claude Code ont contribué au code, aux tests, au diagnostic des erreurs, à la documentation et à la préparation de la livraison. L’auteur reste responsable des choix de conception et des livrables.
