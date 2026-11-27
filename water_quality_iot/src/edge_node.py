"""Main virtual ESP32-S3 edge gateway loop: generate -> save -> publish/buffer."""

from __future__ import annotations

import argparse
import json
import logging
import math
import signal
import sys
import time
from pathlib import Path
from typing import Any, Protocol

from src.commands import HELP_TEXT, Command, CommandReceiver
from src.store import TelemetryStore, now_ms

LOG = logging.getLogger("edge_node")


class TransportProtocol(Protocol):
    """Minimal transport interface satisfied by both DryRunTransport and MQTTPublisher."""

    def is_connected(self, node_id: str) -> bool: ...
    def connect(self, node_id: str) -> bool: ...
    def disconnect_all(self) -> None: ...
    def publish_batch(self, node_id: str, payload: list[dict[str, Any]]) -> bool: ...


class DryRunTransport:
    """In-memory loopback transport used to verify Step B store-and-forward offline/online."""

    def __init__(self, node_ids: list[str]) -> None:
        self._connected = {nid: True for nid in node_ids}
        self._forced_outage = False
        self.published_batches: list[tuple[str, list[dict[str, Any]]]] = []

    def set_outage(self, offline: bool) -> None:
        self._forced_outage = offline
        if offline:
            for nid in self._connected:
                self._connected[nid] = False

    def is_connected(self, node_id: str) -> bool:
        return (not self._forced_outage) and self._connected.get(node_id, False)

    def connect(self, node_id: str) -> bool:
        if self._forced_outage:
            return False
        self._connected[node_id] = True
        return True

    def disconnect_all(self) -> None:
        for nid in self._connected:
            self._connected[nid] = False

    def publish_batch(self, node_id: str, payload: list[dict[str, Any]]) -> bool:
        if not self.is_connected(node_id):
            return False
        self.published_batches.append((node_id, payload))
        return True


class FallbackBaselineSource:
    """Temporary baseline generator used in Step B before Step A's physics simulator is added."""

    def __init__(self, nodes: list[dict[str, Any]]) -> None:
        self.nodes = nodes
        self.step = 0
        self.event_active = False
        self.supply_cut_nodes: set[str] = set()

    def trigger_event(self, target: str | None = None) -> None:
        self.event_active = True

    def clear_event(self) -> None:
        self.event_active = False

    def set_supply_cut(self, cut: bool, target: str | None = None) -> None:
        for node in self.nodes:
            if target is None or node["node_id"] == target:
                if cut:
                    self.supply_cut_nodes.add(node["node_id"])
                else:
                    self.supply_cut_nodes.discard(node["node_id"])

    def next_readings(self, ts_ms: int | None = None) -> list[dict[str, Any]]:
        stamp = now_ms() if ts_ms is None else ts_ms
        self.step += 1
        out: list[dict[str, Any]] = []
        for idx, node in enumerate(self.nodes):
            nid = node["node_id"]
            phase = self.step * 0.25 + idx
            turb = 4.2 + 0.6 * math.sin(phase)
            tds = 180 + round(8 * math.cos(phase))
            ph = 7.20 - 0.04 * math.sin(phase)
            if self.event_active:
                turb = 140.0 + 25.0 * idx
                tds = 420 + 30 * idx
                ph = 6.35
            flow = 0.0 if nid in self.supply_cut_nodes else round(12.5 + 1.2 * math.sin(phase), 1)
            out.append(
                {
                    "node_id": nid,
                    "ts_ms": stamp,
                    "ph": round(ph, 2),
                    "turbidity_ntu": round(turb, 1),
                    "tds_ppm": float(tds),
                    "water_temp_c": round(20.0 + 0.5 * math.sin(phase * 0.2), 1),
                    "flow_lpm": flow,
                    "latitude": float(node["latitude"]),
                    "longitude": float(node["longitude"]),
                    "rssi_dbm": int(node.get("base_rssi_dbm", -72)),
                }
            )
        return out


class EdgeNodeRunner:
    """Orchestrates acquisition, SQLite persistence, outage toggling, and batched replay."""

    def __init__(
        self,
        config: dict[str, Any],
        store: TelemetryStore,
        source: Any,
        transport: TransportProtocol,
        commands: CommandReceiver,
    ) -> None:
        self.config = config
        self.store = store
        self.source = source
        self.transport = transport
        self.commands = commands
        self.nodes = config["nodes"]
        self.batch_size = int(config["buffer"]["batch_size"])
        self.sample_interval = float(config["sample_interval_sec"])

        mqtt_cfg = config["mqtt"]
        self.reconnect_min = float(mqtt_cfg["reconnect_min_sec"])
        self.reconnect_max = float(mqtt_cfg["reconnect_max_sec"])

        self.outage_simulated = False
        self.running = True
        self.state = "RECONNECTING"
        self._backoff_sec = self.reconnect_min
        self._next_reconnect_at = 0.0

    def _set_state(self, new_state: str, detail: str = "") -> None:
        if new_state != self.state:
            suffix = f" ({detail})" if detail else ""
            LOG.info("STATE %s -> %s%s", self.state, new_state, suffix)
            self.state = new_state

    def _apply_command(self, cmd: Command) -> None:
        LOG.info("COMMAND received source=%s action=%s target=%s", cmd.source, cmd.action, cmd.target)
        if cmd.action == "outage":
            self.outage_simulated = True
            if hasattr(self.transport, "set_outage"):
                self.transport.set_outage(True)
            else:
                self.transport.disconnect_all()
            self._set_state("OFFLINE", "simulated cellular outage enabled")
        elif cmd.action == "online":
            self.outage_simulated = False
            if hasattr(self.transport, "set_outage"):
                self.transport.set_outage(False)
            self._next_reconnect_at = 0.0
            self._backoff_sec = self.reconnect_min
            self._set_state("RECONNECTING", "connectivity restored by command")
        elif cmd.action == "event":
            self.source.trigger_event(cmd.target)
        elif cmd.action == "clear_event":
            self.source.clear_event()
        elif cmd.action == "supply_cut":
            self.source.set_supply_cut(True, cmd.target)
        elif cmd.action == "supply_restore":
            self.source.set_supply_cut(False, cmd.target)
        elif cmd.action == "status":
            stats = self.store.get_stats()
            LOG.info(
                "STATUS state=%s outage=%s total=%d unsynced=%d synced=%d evicted=%d per_node=%s",
                self.state,
                self.outage_simulated,
                stats["total_rows"],
                stats["unsynced_rows"],
                stats["synced_rows"],
                stats["evicted_rows"],
                stats["per_node_depth"],
            )
        elif cmd.action == "help":
            LOG.info(HELP_TEXT)
        elif cmd.action == "quit":
            self.running = False
        else:
            LOG.warning("Unknown command action=%r. %s", cmd.action, HELP_TEXT)

    def _flush_node_buffer(self, node_id: str) -> int:
        flushed_total = 0
        while True:
            batch = self.store.get_unsynced_batch(node_id, limit=self.batch_size)
            if not batch:
                break
            depth = self.store.get_buffer_depth(node_id)
            if depth > len(batch):
                self._set_state("REPLAYING", f"node={node_id} depth={depth}")
            payload = self.store.to_tb_batch_payload(batch, node_buffer_depth=depth)
            ok = self.transport.publish_batch(node_id, payload)
            if not ok:
                LOG.warning(
                    "PUBLISH_FAIL node=%s batch=%d buffer_depth=%d -> staying buffered",
                    node_id,
                    len(batch),
                    depth,
                )
                self._set_state("OFFLINE", f"publish failed for {node_id}")
                break
            row_ids = [int(r["id"]) for r in batch]
            self.store.mark_synced(row_ids)
            flushed_total += len(batch)
            remaining = self.store.get_buffer_depth(node_id)
            LOG.info(
                "FLUSHED node=%s rows=%d oldest_ts=%d remaining_depth=%d",
                node_id,
                len(batch),
                batch[0]["ts_ms"],
                remaining,
            )
        return flushed_total

    def step_once(self, ts_ms: int | None = None) -> None:
        """Execute one non-blocking acquire -> store -> publish/replay cycle."""
        if hasattr(self.source, "due_scenario_commands"):
            for raw_cmd in self.source.due_scenario_commands():
                self.commands.push(raw_cmd, source="scenario")

        for cmd in self.commands.poll():
            self._apply_command(cmd)
        if not self.running:
            return

        # 1. Generate readings and commit EVERY reading to SQLite before any network call.
        readings = self.source.next_readings(ts_ms=ts_ms)
        for reading in readings:
            row_id, evicted = self.store.enqueue(reading)
            for ev in evicted:
                LOG.warning(
                    "EVICTION dropped_id=%d node=%s ts=%d turbidity=%.1f reason=%s",
                    ev["id"],
                    ev["node_id"],
                    ev["ts_ms"],
                    ev["turbidity_ntu"],
                    ev["reason"],
                )
            LOG.info(
                "SAMPLE row=%d %s turb=%.1f NTU pH=%.2f TDS=%.0f ppm temp=%.1fC flow=%.1f L/m",
                row_id,
                reading["node_id"],
                reading["turbidity_ntu"],
                reading["ph"],
                reading["tds_ppm"],
                reading["water_temp_c"],
                reading["flow_lpm"],
            )

        total_depth = self.store.get_buffer_depth()

        # 2. If offline outage is active, remain OFFLINE without blocking or crashing.
        if self.outage_simulated:
            self._set_state("OFFLINE", "outage active")
            LOG.info("BUFFERED offline total_buffer_depth=%d", total_depth)
            return

        # 3. Attempt connection for disconnected nodes with exponential backoff.
        now = time.monotonic()
        any_connected = False
        if now >= self._next_reconnect_at:
            all_ok = True
            for node in self.nodes:
                nid = node["node_id"]
                if not self.transport.is_connected(nid):
                    self._set_state("RECONNECTING", f"connecting {nid}")
                    if not self.transport.connect(nid):
                        all_ok = False
                if self.transport.is_connected(nid):
                    any_connected = True
            if all_ok:
                self._backoff_sec = self.reconnect_min
                self._next_reconnect_at = 0.0
            else:
                self._next_reconnect_at = now + self._backoff_sec
                LOG.warning(
                    "BACKOFF next reconnect retry in %.1fs (buffer_depth=%d)",
                    self._backoff_sec,
                    total_depth,
                )
                self._backoff_sec = min(self.reconnect_max, self._backoff_sec * 2.0)
                if not any_connected:
                    self._set_state("OFFLINE", "broker unreachable")
                    return
        else:
            any_connected = any(self.transport.is_connected(n["node_id"]) for n in self.nodes)
            if not any_connected:
                LOG.info("BUFFERED waiting_backoff total_buffer_depth=%d", total_depth)
                return

        # 4. Drain each connected node's SQLite buffer oldest-first in batches.
        flushed_cycle = 0
        for node in self.nodes:
            nid = node["node_id"]
            if self.transport.is_connected(nid):
                flushed_cycle += self._flush_node_buffer(nid)

        remaining = self.store.get_buffer_depth()
        if remaining == 0 and any(self.transport.is_connected(n["node_id"]) for n in self.nodes):
            self._set_state("ONLINE", f"buffer drained (flushed={flushed_cycle})")

    def run(self, max_ticks: int | None = None) -> None:
        """Run the main loop until `quit` command, SIGINT, or `max_ticks`."""
        LOG.info(
            "EdgeNode starting: nodes=%d wal=%s max_buffer=%d batch_size=%d interval=%.1fs",
            len(self.nodes),
            self.store.get_journal_mode(),
            self.store.max_rows,
            self.batch_size,
            self.sample_interval,
        )
        LOG.info(HELP_TEXT)

        ticks = 0
        try:
            while self.running:
                tick_start = time.monotonic()
                self.step_once()
                ticks += 1
                if max_ticks is not None and ticks >= max_ticks:
                    break
                elapsed = time.monotonic() - tick_start
                sleep_for = max(0.0, self.sample_interval - elapsed)
                if sleep_for > 0 and self.running:
                    time.sleep(sleep_for)
        finally:
            self.commands.stop()
            self.transport.disconnect_all()
            stats = self.store.get_stats()
            LOG.info("SHUTDOWN stats=%s", stats)


def setup_logging(level: str = "INFO", log_file: str | None = None) -> None:
    """Configure concise timestamped console (and optional file) logging."""
    handlers: list[logging.Handler] = [logging.StreamHandler(sys.stdout)]
    if log_file:
        Path(log_file).parent.mkdir(parents=True, exist_ok=True)
        handlers.append(logging.FileHandler(log_file, encoding="utf-8"))
    logging.basicConfig(
        level=getattr(logging, level.upper(), logging.INFO),
        format="%(asctime)s | %(levelname)-7s | %(message)s",
        datefmt="%H:%M:%S",
        handlers=handlers,
        force=True,
    )


def load_config(config_path: Path) -> dict[str, Any]:
    return json.loads(config_path.read_text(encoding="utf-8"))


def main(argv: list[str] | None = None) -> int:
    root = Path(__file__).resolve().parent.parent
    parser = argparse.ArgumentParser(description="Virtual ESP32-S3 water-quality edge node")
    parser.add_argument("--config", default=str(root / "config.json"))
    parser.add_argument("--scenario", default="manual", help="Scenario name in scenarios.json")
    parser.add_argument("--db", default=None, help="Override SQLite buffer DB path")
    parser.add_argument("--command-file", default=str(root / "live_commands.txt"))
    parser.add_argument("--dry-run", action="store_true", help="Use local loopback transport (no MQTT)")
    parser.add_argument("--ticks", type=int, default=None, help="Stop after N sampling ticks")
    parser.add_argument("--interval", type=float, default=None, help="Override sample_interval_sec")
    parser.add_argument("--log-level", default="INFO")
    parser.add_argument("--log-file", default=None)
    args = parser.parse_args(argv)

    setup_logging(args.log_level, args.log_file)
    config = load_config(Path(args.config))
    if args.interval is not None:
        config["sample_interval_sec"] = args.interval

    db_path = Path(args.db) if args.db else (root / config["buffer"]["db_path"])
    store = TelemetryStore(
        db_path=db_path,
        schema_path=root / "schema.sql",
        max_rows=int(config["buffer"]["max_rows"]),
    )

    # Use Step A simulator when available; fall back to Step B baseline source otherwise.
    try:
        from src.simulator import WaterQualitySimulator  # type: ignore
        scenarios_path = root / "scenarios.json"
        source = WaterQualitySimulator(
            config,
            scenarios_path=scenarios_path,
            scenario_name=args.scenario,
        )
    except ImportError:
        source = FallbackBaselineSource(config["nodes"])

    if args.dry_run:
        transport: TransportProtocol = DryRunTransport([n["node_id"] for n in config["nodes"]])
    else:
        try:
            from src.publisher import ThingsBoardMQTTPublisher  # type: ignore
            transport = ThingsBoardMQTTPublisher.from_env(config)
        except ImportError as exc:
            LOG.error("MQTT publisher not yet available (%s); run with --dry-run.", exc)
            store.close()
            return 1

    commands = CommandReceiver(command_file=args.command_file, enable_stdin=True)
    runner = EdgeNodeRunner(config, store, source, transport, commands)

    def _handle_sig(_signum: int, _frame: Any) -> None:
        LOG.info("Interrupt signal received; draining shutdown...")
        runner.running = False

    signal.signal(signal.SIGINT, _handle_sig)
    signal.signal(signal.SIGTERM, _handle_sig)

    try:
        runner.run(max_ticks=args.ticks)
    finally:
        store.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
