-- Schéma PostgreSQL du pipeline météo.
-- Exécuté automatiquement au premier démarrage du conteneur postgres (docker-entrypoint-initdb.d).

-- Points de mesure. Open-Meteo travaille par coordonnées : chaque « station » est une ville.
CREATE TABLE IF NOT EXISTS stations (
    station_id TEXT PRIMARY KEY CHECK (station_id ~ '^[a-z0-9_-]+$'),
    name       TEXT             NOT NULL,
    latitude   DOUBLE PRECISION NOT NULL CHECK (latitude BETWEEN -90 AND 90),
    longitude  DOUBLE PRECISION NOT NULL CHECK (longitude BETWEEN -180 AND 180)
);

-- Une mesure : horaire pour l'historique (lots), au fil de l'eau pour le flux.
-- Clé naturelle : (station_id, measured_at), en UTC.
CREATE TABLE IF NOT EXISTS measurements (
    station_id       TEXT          NOT NULL REFERENCES stations (station_id),
    measured_at      TIMESTAMPTZ   NOT NULL,
    temperature_c    NUMERIC(5, 2) CHECK (temperature_c BETWEEN -90 AND 60),
    humidity_pct     NUMERIC(5, 2) CHECK (humidity_pct BETWEEN 0 AND 100),
    precipitation_mm NUMERIC(6, 2) CHECK (precipitation_mm BETWEEN 0 AND 500),
    wind_speed_kmh   NUMERIC(6, 2) CHECK (wind_speed_kmh BETWEEN 0 AND 500),
    source           TEXT          NOT NULL CHECK (source IN ('batch', 'stream')),
    ingested_at      TIMESTAMPTZ   NOT NULL DEFAULT now(),
    PRIMARY KEY (station_id, measured_at),
    CHECK (num_nonnulls(temperature_c, humidity_pct, precipitation_mm, wind_speed_kmh) > 0)
);

CREATE INDEX IF NOT EXISTS measurements_measured_at_idx ON measurements (measured_at);

-- Données refusées par le chargement par lots, avec la raison.
-- Le hachage du contenu rend la table idempotente : relancer le lot ne duplique pas les rejets.
CREATE TABLE IF NOT EXISTS rejected_measures (
    reject_id    BIGSERIAL   PRIMARY KEY,
    source       TEXT        NOT NULL,
    reason       TEXT        NOT NULL,
    payload      JSONB       NOT NULL,
    payload_hash TEXT        NOT NULL,
    rejected_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (source, payload_hash)
);
