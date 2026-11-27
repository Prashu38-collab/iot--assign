"""Unit tests for SQLite store-and-forward, timestamp preservation, eviction, and hysteresis."""

from __future__ import annotations

import json
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.commands import CommandReceiver
from src.edge_node import DryRunTransport, EdgeNodeRunner
from src.publisher import classify_connack_rc, load_dotenv, next_backoff_delay
from src.simulator import WaterQualitySimulator
from src.store import TelemetryStore


def evaluate_alarm_hysteresis(
    active: dict[str, bool],
    ph: float,
    turbidity_ntu: float,
    tds_ppm: float,
    flow_lpm: float,
) -> dict[str, bool]:
    """Reference mirror of the ThingsBoard Device Profile hysteresis alarm rules."""
    next_state = dict(active)

    # High Turbidity (Warning): create > 50, clear < 40
    if not next_state.get("high_turbidity", False) and turbidity_ntu > 50.0:
        next_state["high_turbidity"] = True
    elif next_state.get("high_turbidity", False) and turbidity_ntu < 40.0:
        next_state["high_turbidity"] = False

    # Gross Contamination (Critical): create > 200, clear < 150
    if not next_state.get("gross_contamination", False) and turbidity_ntu > 200.0:
        next_state["gross_contamination"] = True
    elif next_state.get("gross_contamination", False) and turbidity_ntu < 150.0:
        next_state["gross_contamination"] = False

    # pH Out of Range (Critical): create < 6.5 or > 8.5, clear 6.7 <= ph <= 8.3
    if not next_state.get("ph_out_of_range", False) and (ph < 6.5 or ph > 8.5):
        next_state["ph_out_of_range"] = True
    elif next_state.get("ph_out_of_range", False) and (6.7 <= ph <= 8.3):
        next_state["ph_out_of_range"] = False

    # High TDS (Critical): create > 500, clear < 450
    if not next_state.get("high_tds", False) and tds_ppm > 500.0:
        next_state["high_tds"] = True
    elif next_state.get("high_tds", False) and tds_ppm < 450.0:
        next_state["high_tds"] = False

    # Supply Interruption (Major): create flow == 0, clear flow > 0
    if not next_state.get("supply_interruption", False) and flow_lpm == 0.0:
        next_state["supply_interruption"] = True
    elif next_state.get("supply_interruption", False) and flow_lpm > 0.0:
        next_state["supply_interruption"] = False

    return next_state


class TestStoreAndForward(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self.tmp.name) / "test.db"
        self.schema_path = ROOT / "schema.sql"
        self.config = json.loads((ROOT / "config.json").read_text(encoding="utf-8"))

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def _sample_reading(self, node_id: str = "NODE-01", ts_ms: int = 1700000000000, turb: float = 5.0) -> dict:
        return {
            "node_id": node_id,
            "ts_ms": ts_ms,
            "ph": 7.15,
            "turbidity_ntu": turb,
            "tds_ppm": 180.0,
            "water_temp_c": 20.1,
            "flow_lpm": 12.4,
            "latitude": 27.9225,
            "longitude": 85.1496,
            "rssi_dbm": -68,
        }

    def test_wal_mode_and_oldest_first_timestamp_preservation(self) -> None:
        store = TelemetryStore(self.db_path, self.schema_path, max_rows=100)
        self.addCleanup(store.close)
        self.assertEqual(store.get_journal_mode().lower(), "wal")

        timestamps = [1700000005000, 1700000001000, 1700000003000]
        for ts in timestamps:
            store.enqueue(self._sample_reading(ts_ms=ts))

        batch = store.get_unsynced_batch("NODE-01", limit=10)
        self.assertEqual([r["ts_ms"] for r in batch], [1700000001000, 1700000003000, 1700000005000])

        payload = store.to_tb_batch_payload(batch, node_buffer_depth=3)
        self.assertEqual([item["ts"] for item in payload], [1700000001000, 1700000003000, 1700000005000])
        self.assertEqual(payload[0]["values"]["buffer_depth"], 3)

        store.mark_synced([batch[0]["id"], batch[1]["id"]])
        self.assertEqual(store.get_buffer_depth("NODE-01"), 1)

    def test_eviction_policy_drops_oldest_and_logs(self) -> None:
        store = TelemetryStore(self.db_path, self.schema_path, max_rows=3)
        self.addCleanup(store.close)

        for i in range(5):
            _, evicted = store.enqueue(self._sample_reading(ts_ms=1000 + i * 1000, turb=10.0 + i))
            if i < 3:
                self.assertEqual(evicted, [])
            else:
                self.assertEqual(len(evicted), 1)
                self.assertEqual(evicted[0]["ts_ms"], 1000 + (i - 3) * 1000)

        remaining = store.get_unsynced_batch("NODE-01", limit=10)
        self.assertEqual([r["ts_ms"] for r in remaining], [3000, 4000, 5000])
        self.assertEqual(store.get_stats()["evicted_rows"], 2)

    def test_outage_buffers_and_reconnect_replays_preserving_timestamps(self) -> None:
        store = TelemetryStore(self.db_path, self.schema_path, max_rows=100)
        self.addCleanup(store.close)
        source = WaterQualitySimulator(self.config)
        transport = DryRunTransport([n["node_id"] for n in self.config["nodes"]])
        cmds = CommandReceiver(enable_stdin=False)
        self.addCleanup(cmds.stop)
        runner = EdgeNodeRunner(self.config, store, source, transport, cmds)

        # Tick 1 online
        runner.step_once(ts_ms=1000000)
        self.assertEqual(store.get_buffer_depth(), 0)

        # Simulate outage across ticks 2..4
        cmds.push("outage")
        runner.step_once(ts_ms=1002000)
        runner.step_once(ts_ms=1004000)
        runner.step_once(ts_ms=1006000)
        self.assertEqual(store.get_buffer_depth(), 9)  # 3 ticks * 3 nodes

        # Restore online -> batched replay drains all 12 rows (9 buffered + 3 new)
        cmds.push("online")
        runner.step_once(ts_ms=1008000)
        self.assertEqual(store.get_buffer_depth(), 0)

        node1_ts = [
            item["ts"]
            for nid, batch in transport.published_batches
            if nid == "NODE-01"
            for item in batch
        ]
        self.assertEqual(node1_ts, [1000000, 1002000, 1004000, 1006000, 1008000])

    def test_hysteresis_deadband_prevents_flapping(self) -> None:
        state: dict[str, bool] = {}
        # Oscillating around 50 NTU without dropping below 40 stays latched True
        state = evaluate_alarm_hysteresis(state, ph=7.1, turbidity_ntu=52.0, tds_ppm=200.0, flow_lpm=10.0)
        self.assertTrue(state["high_turbidity"])
        state = evaluate_alarm_hysteresis(state, ph=7.1, turbidity_ntu=49.0, tds_ppm=200.0, flow_lpm=10.0)
        self.assertTrue(state["high_turbidity"])
        state = evaluate_alarm_hysteresis(state, ph=7.1, turbidity_ntu=39.5, tds_ppm=200.0, flow_lpm=10.0)
        self.assertFalse(state["high_turbidity"])

        # pH hysteresis: triggers <6.5, stays active at 6.6, clears at 6.7
        state = evaluate_alarm_hysteresis(state, ph=6.4, turbidity_ntu=5.0, tds_ppm=200.0, flow_lpm=10.0)
        self.assertTrue(state["ph_out_of_range"])
        state = evaluate_alarm_hysteresis(state, ph=6.6, turbidity_ntu=5.0, tds_ppm=200.0, flow_lpm=10.0)
        self.assertTrue(state["ph_out_of_range"])
        state = evaluate_alarm_hysteresis(state, ph=6.7, turbidity_ntu=5.0, tds_ppm=200.0, flow_lpm=10.0)
        self.assertFalse(state["ph_out_of_range"])

    def test_simulator_baseline_coupling_and_washout(self) -> None:
        sim = WaterQualitySimulator(self.config, seed=7)
        base = {r["node_id"]: r for r in sim.next_readings(ts_ms=1000000, wall_now=100.0)}
        for r in base.values():
            self.assertTrue(6.8 <= r["ph"] <= 7.6)
            self.assertTrue(2.0 <= r["turbidity_ntu"] <= 8.0)
            self.assertTrue(120 <= r["tds_ppm"] <= 250)
            self.assertTrue(16.0 <= r["water_temp_c"] <= 24.0)
            self.assertTrue(8.0 <= r["flow_lpm"] <= 18.0)

        # Trigger intrusion event at wall_now=100.0 and sample near peak (~18s later)
        sim._event_active = True
        sim._event_start_wall = 100.0
        peak = {r["node_id"]: r for r in sim.next_readings(ts_ms=1018000, wall_now=118.0)}
        # NODE-01 has 0s onset delay -> already at peak; NODE-03 has 16s delay -> just starting
        self.assertGreater(peak["NODE-01"]["turbidity_ntu"], 200.0)
        self.assertGreater(peak["NODE-01"]["tds_ppm"], base["NODE-01"]["tds_ppm"] + 150)
        self.assertLess(peak["NODE-01"]["ph"], base["NODE-01"]["ph"] - 0.5)
        self.assertGreaterEqual(peak["NODE-01"]["ph"], WaterQualitySimulator.PH_FLOOR)
        self.assertLess(peak["NODE-03"]["turbidity_ntu"], peak["NODE-01"]["turbidity_ntu"])

        # Supply cut forces flow_lpm == 0.0
        sim.set_supply_cut(True, "NODE-02")
        cut = {r["node_id"]: r for r in sim.next_readings(ts_ms=1020000, wall_now=120.0)}
        self.assertEqual(cut["NODE-02"]["flow_lpm"], 0.0)

    def test_publisher_backoff_and_error_classification(self) -> None:
        self.assertEqual(next_backoff_delay(2.0, 2.0, 60.0), 4.0)
        self.assertEqual(next_backoff_delay(32.0, 2.0, 60.0), 60.0)
        self.assertEqual(classify_connack_rc(0)[:2], (True, "ok"))
        self.assertEqual(classify_connack_rc(4)[:2], (False, "auth"))
        self.assertEqual(classify_connack_rc(5)[:2], (False, "auth"))
        self.assertEqual(classify_connack_rc(3)[:2], (False, "network"))

        env_file = Path(self.tmp.name) / ".env"
        env_file.write_text("SAMPLE_KEY_XYZ=hello_world\n", encoding="utf-8")
        loaded = load_dotenv(env_file)
        self.assertEqual(loaded["SAMPLE_KEY_XYZ"], "hello_world")


if __name__ == "__main__":
    unittest.main()
