-- Capa de servicio del prototipo: misma tabla `detections` del Objetivo 3
-- (particionada por mes sobre `timestamp`, índices (plate, ts), (camera_id, ts), (ts))
-- extendida con las columnas del evento v2 y las marcas de tiempo por etapa.
-- `timestamp` = capture_ts del evento (tiempo de captura del cuadro del mejor recorte).
-- Se mantiene el nombre `timestamp` para reutilizar sin cambios las consultas
-- W1-W5 de analytics/workloads.

CREATE TABLE IF NOT EXISTS detections (
    event_id        TEXT        NOT NULL,
    run_id          TEXT        NOT NULL,
    source          TEXT        NOT NULL,          -- video | sim_replay
    camera_id       INTEGER     NOT NULL,
    track_id        INTEGER,
    plate           TEXT        NOT NULL,          -- '' si el OCR no produjo placa válida
    plate_valid     BOOLEAN,
    ocr_engine      TEXT,
    ocr_confidence  REAL,
    det_confidence  REAL,
    x1 REAL, y1 REAL, x2 REAL, y2 REAL,
    timestamp       TIMESTAMPTZ NOT NULL,          -- capture_ts
    emit_ts         TIMESTAMPTZ,
    kafka_ts        TIMESTAMPTZ,                   -- LogAppendTime del broker
    ingest_ts       TIMESTAMPTZ,                   -- inicio del microlote de Spark
    lake_commit_ts  TIMESTAMPTZ,                   -- fin de la escritura Delta del microlote
    batch_id        BIGINT,
    latitude        DOUBLE PRECISION,
    longitude       DOUBLE PRECISION,
    -- Campos del Objetivo 3 (solo los trae el replay del histórico simulado)
    vehicle_id      BIGINT,
    node_id         BIGINT,
    edge_id         TEXT,
    speed_kmh       REAL,
    vehicle_type    TEXT,
    vehicle_color   TEXT,
    heading_deg     REAL,
    pg_row_ts       TIMESTAMPTZ DEFAULT clock_timestamp(), -- reloj de PostgreSQL al insertar la fila
    -- Segunda opinión (OLMoCR asíncrono). `plate` es la lectura vigente;
    -- `plate_online` conserva la lectura original de EasyOCR.
    so_requested    BOOLEAN,
    plate_online    TEXT,
    plate_valid_online BOOLEAN,
    plate_source    TEXT DEFAULT 'online',     -- online | olmocr | online_kept
    so_plate        TEXT,
    so_valid        BOOLEAN,
    so_engine       TEXT,
    so_latency_ms   REAL,
    so_error        TEXT,
    corrected_pg_ts TIMESTAMPTZ                -- reloj de PostgreSQL al aplicar la corrección
) PARTITION BY RANGE (timestamp);

CREATE TABLE IF NOT EXISTS detections_2026_05 PARTITION OF detections FOR VALUES FROM ('2026-05-01') TO ('2026-06-01');
CREATE TABLE IF NOT EXISTS detections_2026_06 PARTITION OF detections FOR VALUES FROM ('2026-06-01') TO ('2026-07-01');
CREATE TABLE IF NOT EXISTS detections_2026_07 PARTITION OF detections FOR VALUES FROM ('2026-07-01') TO ('2026-08-01');
CREATE TABLE IF NOT EXISTS detections_2026_08 PARTITION OF detections FOR VALUES FROM ('2026-08-01') TO ('2026-09-01');
CREATE TABLE IF NOT EXISTS detections_2026_09 PARTITION OF detections FOR VALUES FROM ('2026-09-01') TO ('2026-10-01');
CREATE TABLE IF NOT EXISTS detections_2026_10 PARTITION OF detections FOR VALUES FROM ('2026-10-01') TO ('2026-11-01');
CREATE TABLE IF NOT EXISTS detections_2026_11 PARTITION OF detections FOR VALUES FROM ('2026-11-01') TO ('2026-12-01');
CREATE TABLE IF NOT EXISTS detections_2026_12 PARTITION OF detections FOR VALUES FROM ('2026-12-01') TO ('2027-01-01');
CREATE TABLE IF NOT EXISTS detections_default PARTITION OF detections DEFAULT;

CREATE INDEX IF NOT EXISTS detections_plate_ts_idx ON detections (plate, timestamp);
CREATE INDEX IF NOT EXISTS detections_cam_ts_idx   ON detections (camera_id, timestamp);
CREATE INDEX IF NOT EXISTS detections_ts_idx       ON detections (timestamp);
CREATE INDEX IF NOT EXISTS detections_run_idx      ON detections (run_id);
CREATE INDEX IF NOT EXISTS detections_event_idx    ON detections (event_id);

-- Correcciones de la segunda opinión (upsert por event_id). El aplicador del job de
-- Spark las vuelca a `detections` (PostgreSQL) y al lago (Delta MERGE) en segundo plano.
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

-- Un registro por microlote de Spark (lo escribe el job de streaming tras cada lote).
-- pg_commit_ts = reloj de Spark cuando la escritura JDBC del lote terminó (filas visibles).
CREATE TABLE IF NOT EXISTS e2e_batches (
    session_id      TEXT,
    batch_id        BIGINT,
    n_rows          BIGINT,
    trigger_ts      TIMESTAMPTZ,
    lake_commit_ts  TIMESTAMPTZ,
    pg_commit_ts    TIMESTAMPTZ,
    delta_ms        DOUBLE PRECISION,
    jdbc_ms         DOUBLE PRECISION,
    PRIMARY KEY (session_id, batch_id)
);
