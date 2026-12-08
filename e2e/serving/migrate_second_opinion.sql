-- Migración idempotente para una base creada antes de la segunda opinión
-- (schema.sql ya la incluye en instalaciones nuevas). Conserva los datos existentes.
--   docker exec -i e2e-postgres psql -U tesis -d e2e < e2e/serving/migrate_second_opinion.sql
ALTER TABLE detections ADD COLUMN IF NOT EXISTS so_requested       BOOLEAN;
ALTER TABLE detections ADD COLUMN IF NOT EXISTS plate_online       TEXT;
ALTER TABLE detections ADD COLUMN IF NOT EXISTS plate_valid_online BOOLEAN;
ALTER TABLE detections ADD COLUMN IF NOT EXISTS plate_source       TEXT DEFAULT 'online';
ALTER TABLE detections ADD COLUMN IF NOT EXISTS so_plate           TEXT;
ALTER TABLE detections ADD COLUMN IF NOT EXISTS so_valid           BOOLEAN;
ALTER TABLE detections ADD COLUMN IF NOT EXISTS so_engine          TEXT;
ALTER TABLE detections ADD COLUMN IF NOT EXISTS so_latency_ms      REAL;
ALTER TABLE detections ADD COLUMN IF NOT EXISTS so_error           TEXT;
ALTER TABLE detections ADD COLUMN IF NOT EXISTS corrected_pg_ts    TIMESTAMPTZ;
CREATE INDEX IF NOT EXISTS detections_event_idx ON detections (event_id);

CREATE TABLE IF NOT EXISTS plate_corrections (
    event_id        TEXT PRIMARY KEY,
    run_id          TEXT,
    plate           TEXT,
    plate_valid     BOOLEAN,
    engine          TEXT,
    latency_ms      DOUBLE PRECISION,
    error           TEXT,
    capture_ts      TIMESTAMPTZ,
    request_ts      TIMESTAMPTZ,
    so_done_ts      TIMESTAMPTZ,
    emit_ts         TIMESTAMPTZ,
    kafka_ts        TIMESTAMPTZ,
    ingest_ts       TIMESTAMPTZ,
    received_pg_ts  TIMESTAMPTZ DEFAULT clock_timestamp(),
    applied_pg_ts   TIMESTAMPTZ,
    applied_lake_ts TIMESTAMPTZ
);
