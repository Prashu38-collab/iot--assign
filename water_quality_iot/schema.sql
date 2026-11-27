-- SQLite schema for ITS67404 Task 3 Edge Resilience Store-and-Forward Buffer
-- WAL mode allows concurrent reads (inspection/metrics) during active edge writes.
PRAGMA journal_mode = WAL;
PRAGMA synchronous = NORMAL;
PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS telemetry_queue (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    node_id         TEXT    NOT NULL,
    ts_ms           INTEGER NOT NULL,  -- Original sensor acquisition time (Unix epoch ms)
    ph              REAL    NOT NULL,
    turbidity_ntu   REAL    NOT NULL,
    tds_ppm         REAL    NOT NULL,
    water_temp_c    REAL    NOT NULL,
    flow_lpm        REAL    NOT NULL,
    latitude        REAL    NOT NULL,
    longitude       REAL    NOT NULL,
    rssi_dbm        INTEGER NOT NULL,  -- Simulated cellular RSSI (dBm) for fleet health table
    synced          INTEGER NOT NULL DEFAULT 0 CHECK (synced IN (0, 1)),
    created_at_ms   INTEGER NOT NULL,
    synced_at_ms    INTEGER
);

-- Index supports oldest-first (ts_ms ASC, id ASC) batch replay per node.
CREATE INDEX IF NOT EXISTS idx_telemetry_unsynced
    ON telemetry_queue (synced, node_id, ts_ms ASC, id ASC);

-- Audit table recording every buffer eviction when max_buffer_rows is reached.
CREATE TABLE IF NOT EXISTS eviction_log (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    evicted_at_ms   INTEGER NOT NULL,
    dropped_row_id  INTEGER NOT NULL,
    node_id         TEXT    NOT NULL,
    ts_ms           INTEGER NOT NULL,
    turbidity_ntu   REAL    NOT NULL,
    reason          TEXT    NOT NULL
);

