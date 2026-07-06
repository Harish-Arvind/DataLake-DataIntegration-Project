-- Curated zone schema for paris-cycling-lake.
-- Applied once against the `lake_curated` database on first container start.

CREATE TABLE IF NOT EXISTS stations (
    station_id  VARCHAR(32) PRIMARY KEY,
    name        TEXT NOT NULL,
    lat         DOUBLE PRECISION NOT NULL,
    lon         DOUBLE PRECISION NOT NULL,
    capacity    INTEGER NOT NULL CHECK (capacity >= 0),
    first_seen  TIMESTAMPTZ NOT NULL,
    last_seen   TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS station_availability (
    station_id       VARCHAR(32) NOT NULL REFERENCES stations(station_id),
    observed_at      TIMESTAMPTZ NOT NULL,
    bikes_mechanical INTEGER NOT NULL CHECK (bikes_mechanical >= 0),
    bikes_ebike      INTEGER NOT NULL CHECK (bikes_ebike >= 0),
    docks_available  INTEGER NOT NULL CHECK (docks_available >= 0),
    is_renting       BOOLEAN NOT NULL,
    is_returning     BOOLEAN NOT NULL,
    PRIMARY KEY (station_id, observed_at)
);
CREATE INDEX IF NOT EXISTS idx_station_availability_observed_at
    ON station_availability (observed_at);

CREATE TABLE IF NOT EXISTS counter_counts (
    counter_id  VARCHAR(64) NOT NULL,
    site_name   TEXT NOT NULL,
    observed_at TIMESTAMPTZ NOT NULL,
    count       INTEGER NOT NULL CHECK (count >= 0),
    lat         DOUBLE PRECISION,
    lon         DOUBLE PRECISION,
    PRIMARY KEY (counter_id, observed_at)
);
CREATE INDEX IF NOT EXISTS idx_counter_counts_observed_at
    ON counter_counts (observed_at);

CREATE TABLE IF NOT EXISTS station_predictions (
    station_id                VARCHAR(32) NOT NULL,
    predicted_for              TIMESTAMPTZ NOT NULL,
    horizon_minutes            INTEGER NOT NULL,
    predicted_occupancy_ratio  DOUBLE PRECISION NOT NULL,
    model_version               VARCHAR(64) NOT NULL,
    created_at                  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (station_id, predicted_for, horizon_minutes, model_version)
);
CREATE INDEX IF NOT EXISTS idx_station_predictions_predicted_for
    ON station_predictions (predicted_for);

CREATE TABLE IF NOT EXISTS anomalies (
    id             BIGSERIAL PRIMARY KEY,
    entity_type    VARCHAR(32) NOT NULL,
    entity_id      VARCHAR(64) NOT NULL,
    observed_at    TIMESTAMPTZ NOT NULL,
    score          DOUBLE PRECISION NOT NULL,
    reason         TEXT NOT NULL,
    model_version  VARCHAR(64) NOT NULL,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_anomalies_entity ON anomalies (entity_type, entity_id);
CREATE INDEX IF NOT EXISTS idx_anomalies_observed_at ON anomalies (observed_at);

-- Bookkeeping table: one row per ingestion batch (Airflow task or /ingest*
-- API call), consumed by GET /stats to report rejected-record counts and the
-- last successful ingestion timestamp per source without re-scanning MinIO.
CREATE TABLE IF NOT EXISTS ingestion_runs (
    id             BIGSERIAL PRIMARY KEY,
    batch_id       VARCHAR(64) NOT NULL,
    source         VARCHAR(32) NOT NULL,
    dataset        VARCHAR(32) NOT NULL,
    rows_in        INTEGER NOT NULL DEFAULT 0,
    rows_valid     INTEGER NOT NULL DEFAULT 0,
    rows_rejected  INTEGER NOT NULL DEFAULT 0,
    status         VARCHAR(16) NOT NULL,
    error_message  TEXT,
    started_at     TIMESTAMPTZ NOT NULL,
    finished_at    TIMESTAMPTZ,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_ingestion_runs_source
    ON ingestion_runs (source, finished_at DESC);
