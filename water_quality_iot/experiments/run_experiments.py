"""Experimental evaluation runner producing real CSV measurements and summary metrics."""

from __future__ import annotations

import argparse
import csv
import json
import math
import statistics
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.commands import CommandReceiver
from src.edge_node import DryRunTransport, EdgeNodeRunner
from src.simulator import WaterQualitySimulator
from src.store import TelemetryStore


def percentile(sorted_vals: list[float], p: float) -> float:
    """Compute linear-interpolated percentile (0..100) from sorted values."""
    if not sorted_vals:
        return 0.0
    if len(sorted_vals) == 1:
        return float(sorted_vals[0])
    idx = (len(sorted_vals) - 1) * (p / 100.0)
    lo = int(math.floor(idx))
    hi = int(math.ceil(idx))
    if lo == hi:
        return float(sorted_vals[lo])
    frac = idx - lo
    return float(sorted_vals[lo] * (1.0 - frac) + sorted_vals[hi] * frac)


def summarize_series(vals: list[float]) -> dict[str, float]:
    ordered = sorted(float(v) for v in vals)
    return {
        "count": len(ordered),
        "mean": round(statistics.mean(ordered), 3) if ordered else 0.0,
        "median": round(statistics.median(ordered), 3) if ordered else 0.0,
        "p95": round(percentile(ordered, 95.0), 3) if ordered else 0.0,
        "max": round(max(ordered), 3) if ordered else 0.0,
    }


def run_outage_timeseries(config: dict[str, Any], out_csv: Path) -> dict[str, Any]:
    """Run a deterministic 90-tick outage-and-backfill experiment and log every tick."""
    with tempfile.TemporaryDirectory() as tmp:
        db_path = Path(tmp) / "outage_exp.db"
        store = TelemetryStore(db_path, ROOT / "schema.sql", max_rows=int(config["buffer"]["max_rows"]))
        sim = WaterQualitySimulator(config, seed=101)
        transport = DryRunTransport([n["node_id"] for n in config["nodes"]])
        cmds = CommandReceiver(enable_stdin=False)
        runner = EdgeNodeRunner(config, store, sim, transport, cmds)

        rows_out: list[dict[str, Any]] = []
        base_ts_ms = int(time.time() * 1000)
        sim_wall = 0.0
        recovery_start: float | None = None
        recovery_elapsed_sec = 0.0
        peak_buffer_depth = 0

        # Monkeypatch next_readings wall clock so simulated physics advances cleanly at 2s/tick
        orig_next = sim.next_readings
        sim.next_readings = lambda ts_ms=None: orig_next(ts_ms=ts_ms, wall_now=sim_wall)  # type: ignore

        try:
            for tick in range(1, 91):
                sim_wall = tick * 2.0
                ts_ms = base_ts_ms + tick * 2000

                if tick == 10:
                    sim._event_active = True
                    sim._event_start_wall = sim_wall
                elif tick == 25:
                    cmds.push("outage", source="experiment")
                elif tick == 55:
                    cmds.push("online", source="experiment")
                    recovery_start = time.perf_counter()
                elif tick == 75:
                    cmds.push("supply_cut NODE-03", source="experiment")
                elif tick == 85:
                    cmds.push("supply_restore NODE-03", source="experiment")

                before_batches = len(transport.published_batches)
                runner.step_once(ts_ms=ts_ms)
                after_batches = len(transport.published_batches)
                flushed_rows = sum(len(b[1]) for b in transport.published_batches[before_batches:after_batches])

                depth = store.get_buffer_depth()
                peak_buffer_depth = max(peak_buffer_depth, depth)
                if recovery_start is not None and depth == 0 and recovery_elapsed_sec == 0.0:
                    recovery_elapsed_sec = time.perf_counter() - recovery_start

                latest = store.conn.execute(
                    "SELECT node_id, turbidity_ntu, tds_ppm, ph, flow_lpm FROM telemetry_queue WHERE ts_ms = ? ORDER BY node_id;",
                    (ts_ms,),
                ).fetchall()
                by_node = {r["node_id"]: r for r in latest}
                n1 = by_node["NODE-01"]
                n2 = by_node["NODE-02"]
                n3 = by_node["NODE-03"]
                rows_out.append(
                    {
                        "tick": tick,
                        "elapsed_sec": tick * 2.0,
                        "ts_ms": ts_ms,
                        "state": runner.state,
                        "buffer_depth": depth,
                        "flushed_rows": flushed_rows,
                        "n1_turb_ntu": n1["turbidity_ntu"],
                        "n1_tds_ppm": n1["tds_ppm"],
                        "n1_ph": n1["ph"],
                        "n1_flow_lpm": n1["flow_lpm"],
                        "n2_turb_ntu": n2["turbidity_ntu"],
                        "n3_flow_lpm": n3["flow_lpm"],
                    }
                )
            stats = store.get_stats()
        finally:
            cmds.stop()
            store.close()

    with out_csv.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(rows_out[0].keys()))
        writer.writeheader()
        writer.writerows(rows_out)

    generated = stats["total_rows"]
    synced = stats["synced_rows"]
    loss_count = generated - synced
    return {
        "generated_rows": generated,
        "synced_rows": synced,
        "delivery_ratio_pct": round((synced / generated) * 100.0, 2) if generated else 0.0,
        "data_loss_count": loss_count,
        "data_loss_pct": round((loss_count / generated) * 100.0, 2) if generated else 0.0,
        "peak_buffer_depth": peak_buffer_depth,
        "local_recovery_time_sec": round(recovery_elapsed_sec, 4),
    }


def run_batch_sweep(config: dict[str, Any], out_csv: Path, mode: str) -> dict[str, Any]:
    """Sweep batch sizes [1, 5, 10, 25, 50, 100] and measure flush throughput."""
    batch_sizes = [1, 5, 10, 25, 50, 100]
    rows_per_trial = 150  # 50 ticks * 3 nodes

    publisher = None
    if mode == "cloud":
        from src.publisher import ThingsBoardMQTTPublisher
        publisher = ThingsBoardMQTTPublisher.from_env(config)
        for node in config["nodes"]:
            if not publisher.connect(node["node_id"]):
                raise RuntimeError(f"Could not connect {node['node_id']} to ThingsBoard for cloud sweep.")

    results: list[dict[str, Any]] = []
    try:
        for bsize in batch_sizes:
            with tempfile.TemporaryDirectory() as tmp:
                store = TelemetryStore(Path(tmp) / f"sweep_{bsize}.db", ROOT / "schema.sql", max_rows=1000)
                sim = WaterQualitySimulator(config, seed=202)
                base_ts = int(time.time() * 1000) - 600_000
                for step in range(rows_per_trial // 3):
                    for r in sim.next_readings(ts_ms=base_ts + step * 2000, wall_now=step * 2.0):
                        store.enqueue(r)

                t0 = time.perf_counter()
                flushed = 0
                batches_sent = 0
                for node in config["nodes"]:
                    nid = node["node_id"]
                    while True:
                        batch = store.get_unsynced_batch(nid, limit=bsize)
                        if not batch:
                            break
                        payload = store.to_tb_batch_payload(batch, node_buffer_depth=store.get_buffer_depth(nid))
                        if publisher is not None:
                            ok = publisher.publish_batch(nid, payload)
                            if not ok:
                                raise RuntimeError(f"Cloud batch publish failed at batch_size={bsize}")
                        else:
                            # Real JSON serialization step matching wire payload
                            _ = json.dumps(payload, separators=(",", ":"))
                        store.mark_synced([int(r["id"]) for r in batch])
                        flushed += len(batch)
                        batches_sent += 1
                elapsed = time.perf_counter() - t0
                store.close()

                results.append(
                    {
                        "mode": mode,
                        "batch_size": bsize,
                        "rows_flushed": flushed,
                        "batches_sent": batches_sent,
                        "elapsed_sec": round(elapsed, 4),
                        "throughput_rows_per_sec": round(flushed / elapsed, 2) if elapsed > 0 else 0.0,
                    }
                )
    finally:
        if publisher is not None:
            publisher.disconnect_all()

    with out_csv.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(results[0].keys()))
        writer.writeheader()
        writer.writerows(results)

    best = max(results, key=lambda r: r["throughput_rows_per_sec"])
    return {
        "optimal_batch_size": best["batch_size"],
        "peak_flush_throughput_rows_per_sec": best["throughput_rows_per_sec"],
        "sweep_results": results,
    }


def run_latency_trial(config: dict[str, Any], out_csv: Path, mode: str, count: int = 210) -> dict[str, Any]:
    """Measure message latency over >= 200 messages (SQLite write+PUBACK in cloud, or local pipeline)."""
    sim = WaterQualitySimulator(config, seed=303)
    records: list[dict[str, Any]] = []

    with tempfile.TemporaryDirectory() as tmp:
        store = TelemetryStore(Path(tmp) / "latency.db", ROOT / "schema.sql", max_rows=1000)
        publisher = None
        if mode == "cloud":
            from src.publisher import ThingsBoardMQTTPublisher
            publisher = ThingsBoardMQTTPublisher.from_env(config)
            for node in config["nodes"]:
                if not publisher.connect(node["node_id"]):
                    raise RuntimeError(f"Failed to connect {node['node_id']} for cloud latency trial.")

        try:
            ticks = math.ceil(count / len(config["nodes"]))
            msg_idx = 0
            for t in range(ticks):
                readings = sim.next_readings(ts_ms=int(time.time() * 1000), wall_now=t * 2.0)
                for r in readings:
                    if msg_idx >= count:
                        break
                    msg_idx += 1
                    t_start = time.perf_counter()
                    row_id, _ = store.enqueue(r)
                    batch = store.get_unsynced_batch(r["node_id"], limit=1)
                    payload = store.to_tb_batch_payload(batch, node_buffer_depth=1)
                    if publisher is not None:
                        if not publisher.publish_batch(r["node_id"], payload):
                            raise RuntimeError("Publish failed during latency trial")
                    else:
                        _ = json.dumps(payload, separators=(",", ":"))
                    store.mark_synced([row_id])
                    latency_ms = (time.perf_counter() - t_start) * 1000.0
                    records.append(
                        {
                            "msg_index": msg_idx,
                            "node_id": r["node_id"],
                            "ts_ms": r["ts_ms"],
                            "mode": mode,
                            "latency_ms": round(latency_ms, 3),
                        }
                    )
        finally:
            if publisher is not None:
                publisher.disconnect_all()
            store.close()

    with out_csv.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(records[0].keys()))
        writer.writeheader()
        writer.writerows(records)

    stats = summarize_series([r["latency_ms"] for r in records])
    return {"mode": mode, **stats}


def run_alarm_events_trial(config: dict[str, Any], out_csv: Path) -> dict[str, Any]:
    """Measure threshold breach detection across >= 10 alarm transitions using real hysteresis."""
    from tests.test_core import evaluate_alarm_hysteresis

    sim = WaterQualitySimulator(config, seed=404)
    active_by_node: dict[str, dict[str, bool]] = {n["node_id"]: {} for n in config["nodes"]}
    events: list[dict[str, Any]] = []

    sim_wall = 0.0
    for step in range(1, 180):
        sim_wall = step * 2.0
        if step in (5, 95):
            sim._event_active = True
            sim._event_start_wall = sim_wall
        elif step in (50, 145):
            sim.clear_event()
        elif step == 70:
            sim.set_supply_cut(True)
        elif step == 80:
            sim.set_supply_cut(False)

        t_gen = time.perf_counter()
        readings = sim.next_readings(ts_ms=1700000000000 + step * 2000, wall_now=sim_wall)
        for r in readings:
            nid = r["node_id"]
            prev = active_by_node[nid]
            nxt = evaluate_alarm_hysteresis(
                prev,
                ph=r["ph"],
                turbidity_ntu=r["turbidity_ntu"],
                tds_ppm=r["tds_ppm"],
                flow_lpm=r["flow_lpm"],
            )
            eval_ms = (time.perf_counter() - t_gen) * 1000.0
            for rule_name, is_on in nxt.items():
                was_on = prev.get(rule_name, False)
                if is_on and not was_on:
                    events.append(
                        {
                            "event_id": len(events) + 1,
                            "step": step,
                            "node_id": nid,
                            "alarm_type": rule_name,
                            "turbidity_ntu": r["turbidity_ntu"],
                            "tds_ppm": r["tds_ppm"],
                            "ph": r["ph"],
                            "flow_lpm": r["flow_lpm"],
                            "local_eval_delay_ms": round(eval_ms, 4),
                        }
                    )
            active_by_node[nid] = nxt

    with out_csv.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(events[0].keys()))
        writer.writeheader()
        writer.writerows(events)

    summary = summarize_series([e["local_eval_delay_ms"] for e in events])
    return {"alarm_events_count": len(events), "local_eval_delay_ms": summary}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run Task 3 quantitative experiments")
    parser.add_argument("--mode", choices=["local", "cloud"], default="local")
    parser.add_argument("--messages", type=int, default=210)
    args = parser.parse_args(argv)

    config = json.loads((ROOT / "config.json").read_text(encoding="utf-8"))
    out_dir = ROOT / "experiments" / "results"
    out_dir.mkdir(parents=True, exist_ok=True)

    outage_summary = run_outage_timeseries(config, out_dir / "outage_buffer_timeseries.csv")
    sweep_summary = run_batch_sweep(config, out_dir / "batch_sweep.csv", mode=args.mode)
    latency_summary = run_latency_trial(config, out_dir / "latency_messages.csv", mode=args.mode, count=args.messages)
    alarm_summary = run_alarm_events_trial(config, out_dir / "alarm_events.csv")

    summary = {
        "mode": args.mode,
        "outage_experiment": outage_summary,
        "batch_sweep": sweep_summary,
        "latency": latency_summary,
        "alarms": alarm_summary,
    }
    summary_path = out_dir / "experiment_summary.json"
    summary_path.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

