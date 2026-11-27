"""Physically coupled post-flood water-quality simulator for 3 Nepal virtual ESP32-S3 nodes."""

from __future__ import annotations

import json
import math
import random
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any


@dataclass
class _NodeBaselineState:
    """Smooth AR(1) baseline state per node."""

    ph: float
    turbidity_ntu: float
    tds_ppm: float
    water_temp_c: float
    flow_lpm: float
    rssi_dbm: float


class WaterQualitySimulator:
    """Generates coupled water-quality telemetry with AR(1) drift and rainfall intrusion.

    Physical coupling during a silt/sewage intrusion event (excess turbidity dT):
      1. Turbidity rises sharply via a logistic-exponential surge to `peak_ntu`
         (100-800 NTU scaled by node severity), then decays exponentially.
      2. TDS rises with dissolved ion load:
         dTDS = k_tds * dT / (1 + 0.0008 * dT), where k_tds = 1.15 ppm/NTU
         (justified by mixed Himalayan urban stormwater silt-to-dissolved ratios).
      3. pH falls non-linearly due to organic sewage acids buffered by river carbonate:
         dpH = -1.35 * (1 - exp(-0.006 * dT)), clamped at a physical floor of 5.60.
      4. Flow experiences a hydraulic pressure transient at surge onset (+3.5 L/min peak)
         unless `supply_cut` forces `flow_lpm = 0.0`.
    """

    PH_FLOOR = 5.60
    K_TDS = 1.15

    def __init__(
        self,
        config: dict[str, Any],
        scenarios_path: str | Path | None = None,
        scenario_name: str = "manual",
        seed: int = 42,
    ) -> None:
        self.nodes = config["nodes"]
        self.time_compression = float(config.get("time_compression_factor", 30.0))
        self.rng = random.Random(seed)

        self._start_wall = time.monotonic()
        self._last_wall = self._start_wall
        self._sim_minutes = 0.0

        # Active intrusion event state
        self._event_active = False
        self._event_start_wall: float | None = None
        self._event_target: str | None = None
        self._peak_excess_ntu = 310.0
        self._rise_sim_min = 9.0       # ~18s wall time at 30x compression
        self._washout_tau_sim_min = 35.0  # ~70s wall time tau at 30x compression

        self._supply_cut_nodes: set[str] = set()
        self._states: dict[str, _NodeBaselineState] = {}
        for idx, node in enumerate(self.nodes):
            self._states[node["node_id"]] = _NodeBaselineState(
                ph=7.22 - 0.05 * idx,
                turbidity_ntu=4.2 + 0.8 * idx,
                tds_ppm=175.0 + 18.0 * idx,
                water_temp_c=19.8 + 0.4 * idx,
                flow_lpm=12.8 - 0.7 * idx,
                rssi_dbm=float(node.get("base_rssi_dbm", -72)),
            )

        # Optional scripted timeline events from scenarios.json
        self._timeline: list[dict[str, Any]] = []
        self._fired_indices: set[int] = set()
        if scenarios_path is not None and Path(scenarios_path).exists():
            data = json.loads(Path(scenarios_path).read_text(encoding="utf-8"))
            chosen = scenario_name or data.get("default_scenario", "manual")
            scenario_obj = data.get("scenarios", {}).get(chosen, {})
            self._timeline = list(scenario_obj.get("events", []))

    def due_scenario_commands(self, elapsed_wall_sec: float | None = None) -> list[str]:
        """Return any scripted scenario commands whose trigger offset has elapsed."""
        elapsed = (time.monotonic() - self._start_wall) if elapsed_wall_sec is None else elapsed_wall_sec
        due: list[str] = []
        for idx, item in enumerate(self._timeline):
            if idx in self._fired_indices:
                continue
            if elapsed >= float(item["at_sec"]):
                self._fired_indices.add(idx)
                action = str(item["action"])
                target = item.get("target")
                due.append(f"{action} {target}" if target else action)
        return due

    def trigger_event(self, target: str | None = None, peak_excess_ntu: float = 310.0) -> None:
        """Start a rainfall-triggered silt/sewage contamination event."""
        self._event_active = True
        self._event_start_wall = time.monotonic()
        self._event_target = target
        self._peak_excess_ntu = max(100.0, min(800.0, float(peak_excess_ntu)))

    def clear_event(self) -> None:
        """Reset active contamination event back to baseline."""
        self._event_active = False
        self._event_start_wall = None
        self._event_target = None

    def set_supply_cut(self, cut: bool, target: str | None = None) -> None:
        """Enable or clear total supply interruption (flow_lpm = 0.0)."""
        for node in self.nodes:
            nid = node["node_id"]
            if target is None or nid == target:
                if cut:
                    self._supply_cut_nodes.add(nid)
                else:
                    self._supply_cut_nodes.discard(nid)

    @staticmethod
    def _ar1_step(current: float, mean: float, phi: float, sigma: float, rng: random.Random, lo: float, hi: float) -> float:
        """Advance an Ornstein-Uhlenbeck / AR(1) mean-reverting baseline."""
        nxt = mean + phi * (current - mean) + sigma * math.sqrt(max(0.0, 1.0 - phi * phi)) * rng.gauss(0.0, 1.0)
        return max(lo, min(hi, nxt))

    def _intrusion_curve(self, node: dict[str, Any], wall_now: float) -> tuple[float, float]:
        """Return `(excess_turbidity_ntu, flow_transient_lpm)` for one node."""
        if not self._event_active or self._event_start_wall is None:
            return 0.0, 0.0
        if self._event_target is not None and self._event_target != node["node_id"]:
            return 0.0, 0.0

        onset_delay = float(node.get("onset_delay_sec", 0.0))
        local_wall_elapsed = wall_now - self._event_start_wall - onset_delay
        if local_wall_elapsed <= 0.0:
            return 0.0, 0.0

        tau_sim = (local_wall_elapsed * self.time_compression) / 60.0
        severity = float(node.get("severity_multiplier", 1.0))
        peak = min(800.0, self._peak_excess_ntu * severity)

        if tau_sim <= self._rise_sim_min:
            # Fast logistic-exponential rise to peak
            k_r = 4.0 / self._rise_sim_min
            frac = (1.0 - math.exp(-k_r * tau_sim)) / (1.0 - math.exp(-k_r * self._rise_sim_min))
            excess_turb = peak * frac
            # Positive hydraulic pressure surge during rising limb
            flow_transient = 3.8 * severity * math.sin(math.pi * (tau_sim / self._rise_sim_min))
        else:
            # Slow exponential washout after peak
            after = tau_sim - self._rise_sim_min
            excess_turb = peak * math.exp(-after / self._washout_tau_sim_min)
            # Minor intake silt restriction tail
            flow_transient = -1.2 * severity * math.exp(-after / self._washout_tau_sim_min)
            if excess_turb < 0.5:
                excess_turb = 0.0

        return excess_turb, flow_transient

    def next_readings(self, ts_ms: int | None = None, wall_now: float | None = None) -> list[dict[str, Any]]:
        """Generate one coupled telemetry sample per configured node."""
        stamp = int(time.time() * 1000) if ts_ms is None else int(ts_ms)
        now_w = time.monotonic() if wall_now is None else float(wall_now)
        dt_wall = max(0.0, now_w - self._last_wall)
        self._last_wall = now_w
        self._sim_minutes += (dt_wall * self.time_compression) / 60.0

        # Diurnal water temperature target (16-24 C across 24 simulated hours)
        diurnal_phase = 2.0 * math.pi * ((self._sim_minutes / 1440.0) - 0.25)
        diurnal_temp = 20.0 + 2.4 * math.sin(diurnal_phase)

        readings: list[dict[str, Any]] = []
        for idx, node in enumerate(self.nodes):
            nid = node["node_id"]
            st = self._states[nid]

            # 1. Advance smooth AR(1) baselines within nominal ranges
            st.ph = self._ar1_step(st.ph, 7.20 - 0.04 * idx, 0.90, 0.08, self.rng, 6.80, 7.60)
            st.turbidity_ntu = self._ar1_step(st.turbidity_ntu, 4.5 + 0.6 * idx, 0.88, 0.7, self.rng, 2.0, 8.0)
            st.tds_ppm = self._ar1_step(st.tds_ppm, 180.0 + 15.0 * idx, 0.92, 12.0, self.rng, 120.0, 250.0)
            st.water_temp_c = self._ar1_step(st.water_temp_c, diurnal_temp + 0.3 * idx, 0.90, 0.25, self.rng, 16.0, 24.0)
            st.flow_lpm = self._ar1_step(st.flow_lpm, 13.0 - 0.6 * idx, 0.88, 0.9, self.rng, 8.0, 18.0)
            base_rssi = float(node.get("base_rssi_dbm", -72))
            st.rssi_dbm = self._ar1_step(st.rssi_dbm, base_rssi, 0.85, 2.0, self.rng, -95.0, -55.0)

            # 2. Compute rainfall-triggered intrusion and physical parameter coupling
            excess_turb, flow_transient = self._intrusion_curve(node, now_w)
            turbidity = round(st.turbidity_ntu + excess_turb, 1)

            delta_tds = (self.K_TDS * excess_turb) / (1.0 + 0.0008 * excess_turb)
            tds = round(st.tds_ppm + delta_tds, 0)

            delta_ph = -1.35 * (1.0 - math.exp(-0.006 * excess_turb))
            ph = round(max(self.PH_FLOOR, st.ph + delta_ph), 2)

            if nid in self._supply_cut_nodes:
                flow = 0.0
            else:
                flow = round(max(0.5, st.flow_lpm + flow_transient), 1)

            rssi = int(round(st.rssi_dbm - (4.0 if excess_turb > 50.0 else 0.0)))

            readings.append(
                {
                    "node_id": nid,
                    "ts_ms": stamp,
                    "ph": ph,
                    "turbidity_ntu": turbidity,
                    "tds_ppm": float(tds),
                    "water_temp_c": round(st.water_temp_c, 1),
                    "flow_lpm": flow,
                    "latitude": float(node["latitude"]),
                    "longitude": float(node["longitude"]),
                    "rssi_dbm": rssi,
                }
            )
        return readings

