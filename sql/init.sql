BEGIN;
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

INSERT INTO stations (station_id, name, latitude, longitude) VALUES
    ('paris', 'Paris', 48.85341, 2.34880),
    ('lille', 'Lille', 50.63391, 3.05512),
    ('lyon', 'Lyon', 45.74906, 4.84789),
    ('annecy', 'Annecy', 45.90878, 6.12565),
    ('geneve', 'Genève', 46.20222, 6.14569)
ON CONFLICT (station_id) DO NOTHING;
COMMIT;
