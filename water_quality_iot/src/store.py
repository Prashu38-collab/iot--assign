"""SQLite write-ahead store-and-forward buffer for edge resilience."""

from __future__ import annotations

import sqlite3
import time
from pathlib import Path
from typing import Any


def now_ms() -> int:
    """Return current Unix timestamp in milliseconds."""
    return int(time.time() * 1000)


class TelemetryStore:
    """Persistent WAL-backed SQLite queue that acts as the edge source of truth.

    Eviction policy: oldest-first (FIFO) when unsynced rows reach `max_rows`.
    Justification for flood monitoring: during multi-day cellular outages,
    retaining the most recent readings lets municipal operators know whether
    a water source is *currently* contaminated or has washed out, whereas
    dropping new readings would blind responders to fresh contamination surges.
    """

    def __init__(
        self,
        db_path: str | Path,
        schema_path: str | Path,
        max_rows: int = 3000,
    ) -> None:
        if max_rows < 1:
            raise ValueError("max_rows must be >= 1")
        self.db_path = Path(db_path)
        self.schema_path = Path(schema_path)
        self.max_rows = max_rows
        self.db_path.parent.mkdir(parents=True, exist_ok=True)

        self.conn = sqlite3.connect(str(self.db_path), timeout=10.0)
        self.conn.row_factory = sqlite3.Row
        self._init_schema()

    def _init_schema(self) -> None:
        schema_sql = self.schema_path.read_text(encoding="utf-8")
        self.conn.executescript(schema_sql)
        mode = self.conn.execute("PRAGMA journal_mode;").fetchone()[0]
        if str(mode).lower() != "wal":
            raise RuntimeError(f"Expected SQLite WAL mode, got {mode!r}")

    def close(self) -> None:
        """Checkpoint WAL and close the SQLite connection."""
        try:
            self.conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")
        except sqlite3.Error:
            pass
        self.conn.close()

    def get_journal_mode(self) -> str:
        """Return the active SQLite journal mode."""
        return str(self.conn.execute("PRAGMA journal_mode;").fetchone()[0])

    def get_buffer_depth(self, node_id: str | None = None) -> int:
        """Return count of unsynced rows (overall or for a specific node)."""
        if node_id is None:
            row = self.conn.execute(
                "SELECT COUNT(*) FROM telemetry_queue WHERE synced = 0;"
            ).fetchone()
        else:
            row = self.conn.execute(
                "SELECT COUNT(*) FROM telemetry_queue WHERE synced = 0 AND node_id = ?;",
                (node_id,),
            ).fetchone()
        return int(row[0])

    def enqueue(self, reading: dict[str, Any]) -> tuple[int, list[dict[str, Any]]]:
        """Persist one reading to SQLite BEFORE any publish attempt.

        If unsynced rows have reached `max_rows`, evict the oldest unsynced
        row(s) first and record each eviction in `eviction_log`.
        Returns `(inserted_row_id, evicted_rows)`.
        """
        created_ms = now_ms()
        evicted: list[dict[str, Any]] = []

        with self.conn:
            unsynced = self.get_buffer_depth()
            overflow = unsynced - self.max_rows + 1
            if overflow > 0:
                victims = self.conn.execute(
                    """
                    SELECT id, node_id, ts_ms, turbidity_ntu
                    FROM telemetry_queue
                    WHERE synced = 0
                    ORDER BY ts_ms ASC, id ASC
                    LIMIT ?;
                    """,
                    (overflow,),
                ).fetchall()
                for v in victims:
                    victim_dict = {
                        "id": int(v["id"]),
                        "node_id": str(v["node_id"]),
                        "ts_ms": int(v["ts_ms"]),
                        "turbidity_ntu": float(v["turbidity_ntu"]),
                        "reason": f"buffer_full_oldest_first(max={self.max_rows})",
                    }
                    self.conn.execute(
                        """
                        INSERT INTO eviction_log
                            (evicted_at_ms, dropped_row_id, node_id, ts_ms, turbidity_ntu, reason)
                        VALUES (?, ?, ?, ?, ?, ?);
                        """,
                        (
                            created_ms,
                            victim_dict["id"],
                            victim_dict["node_id"],
                            victim_dict["ts_ms"],
                            victim_dict["turbidity_ntu"],
                            victim_dict["reason"],
                        ),
                    )
                    self.conn.execute(
                        "DELETE FROM telemetry_queue WHERE id = ?;",
                        (victim_dict["id"],),
                    )
                    evicted.append(victim_dict)

            cur = self.conn.execute(
                """
                INSERT INTO telemetry_queue (
                    node_id, ts_ms, ph, turbidity_ntu, tds_ppm,
                    water_temp_c, flow_lpm, latitude, longitude,
                    rssi_dbm, synced, created_at_ms
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?);
                """,
                (
                    str(reading["node_id"]),
                    int(reading["ts_ms"]),
                    float(reading["ph"]),
                    float(reading["turbidity_ntu"]),
                    float(reading["tds_ppm"]),
                    float(reading["water_temp_c"]),
                    float(reading["flow_lpm"]),
                    float(reading["latitude"]),
                    float(reading["longitude"]),
                    int(reading.get("rssi_dbm", -70)),
                    created_ms,
                ),
            )
            row_id = int(cur.lastrowid)

        return row_id, evicted

    def get_unsynced_batch(self, node_id: str, limit: int = 25) -> list[dict[str, Any]]:
        """Read oldest-first unsynced rows for one node."""
        rows = self.conn.execute(
            """
            SELECT id, node_id, ts_ms, ph, turbidity_ntu, tds_ppm,
                   water_temp_c, flow_lpm, latitude, longitude, rssi_dbm
            FROM telemetry_queue
            WHERE node_id = ? AND synced = 0
            ORDER BY ts_ms ASC, id ASC
            LIMIT ?;
            """,
            (node_id, limit),
        ).fetchall()
        return [dict(r) for r in rows]

    def mark_synced(self, row_ids: list[int], synced_at_ms: int | None = None) -> int:
        """Mark confirmed QoS 1 rows as synced in SQLite."""
        if not row_ids:
            return 0
        stamp = now_ms() if synced_at_ms is None else int(synced_at_ms)
        placeholders = ",".join("?" for _ in row_ids)
        with self.conn:
            cur = self.conn.execute(
                f"UPDATE telemetry_queue SET synced = 1, synced_at_ms = ? WHERE id IN ({placeholders});",
                [stamp, *row_ids],
            )
            return int(cur.rowcount)

    def get_stats(self) -> dict[str, Any]:
        """Return aggregate and per-node buffer counters."""
        totals = self.conn.execute(
            """
            SELECT
                COUNT(*) AS total_rows,
                COALESCE(SUM(CASE WHEN synced = 0 THEN 1 ELSE 0 END), 0) AS unsynced_rows,
                COALESCE(SUM(CASE WHEN synced = 1 THEN 1 ELSE 0 END), 0) AS synced_rows
            FROM telemetry_queue;
            """
        ).fetchone()
        evicted = self.conn.execute("SELECT COUNT(*) FROM eviction_log;").fetchone()[0]
        per_node_rows = self.conn.execute(
            """
            SELECT node_id, COUNT(*) AS depth
            FROM telemetry_queue
            WHERE synced = 0
            GROUP BY node_id;
            """
        ).fetchall()
        return {
            "total_rows": int(totals["total_rows"]),
            "unsynced_rows": int(totals["unsynced_rows"]),
            "synced_rows": int(totals["synced_rows"]),
            "evicted_rows": int(evicted),
            "per_node_depth": {str(r["node_id"]): int(r["depth"]) for r in per_node_rows},
        }

    @staticmethod
    def to_tb_batch_payload(
        rows: list[dict[str, Any]],
        node_buffer_depth: int | None = None,
    ) -> list[dict[str, Any]]:
        """Format queued rows into ThingsBoard client-timestamped array payload.

        Preserves original Unix epoch milliseconds (`ts`) so ThingsBoard
        backfills historical points accurately after an outage.
        """
        payload: list[dict[str, Any]] = []
        for row in rows:
            values: dict[str, Any] = {
                "ph": row["ph"],
                "turbidity_ntu": row["turbidity_ntu"],
                "tds_ppm": row["tds_ppm"],
                "water_temp_c": row["water_temp_c"],
                "flow_lpm": row["flow_lpm"],
                "latitude": row["latitude"],
                "longitude": row["longitude"],
                "rssi_dbm": row["rssi_dbm"],
            }
            if node_buffer_depth is not None:
                values["buffer_depth"] = node_buffer_depth
            payload.append({"ts": int(row["ts_ms"]), "values": values})
        return payload

