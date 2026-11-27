"""Generate publication-grade figures from real CSV experiment outputs."""

from __future__ import annotations

import csv
import json
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

ROOT = Path(__file__).resolve().parent.parent
RESULTS_DIR = ROOT / "experiments" / "results"
FIG_DIR = ROOT / "manuscript" / "figures"


def _read_csv(path: Path) -> list[dict[str, str]]:
    with path.open("r", encoding="utf-8") as fh:
        return list(csv.DictReader(fh))


def plot_buffer_and_event(outage_csv: Path, fig_dir: Path) -> None:
    rows = _read_csv(outage_csv)
    t = [float(r["elapsed_sec"]) for r in rows]
    depth = [int(r["buffer_depth"]) for r in rows]
    n1_turb = [float(r["n1_turb_ntu"]) for r in rows]
    n2_turb = [float(r["n2_turb_ntu"]) for r in rows]
    n1_ph = [float(r["n1_ph"]) for r in rows]
    n1_tds = [float(r["n1_tds_ppm"]) for r in rows]
    n3_flow = [float(r["n3_flow_lpm"]) for r in rows]

    # Figure 1: Buffer depth over time during outage and backfill
    fig, ax = plt.subplots(figsize=(7.2, 3.6), dpi=300)
    ax.plot(t, depth, color="#1f4e79", linewidth=2.0, label="Unsynced SQLite rows")
    ax.axvspan(50, 110, color="#fde2e2", alpha=0.65, label="Simulated cellular outage")
    ax.set_xlabel("Elapsed Time (s)")
    ax.set_ylabel("Buffer Depth (rows)")
    ax.set_title("SQLite Store-and-Forward Buffer Depth Across Outage and Batched Replay")
    ax.grid(True, linestyle="--", alpha=0.4)
    ax.legend(loc="upper right", frameon=True)
    fig.tight_layout()
    fig.savefig(fig_dir / "fig_buffer_depth.png")
    plt.close(fig)

    # Figure 2: Coupled water-quality contamination dynamics + hysteresis thresholds
    fig, (ax1, ax2) = plt.subplots(2, 1, figsize=(7.2, 5.2), dpi=300, sharex=True)
    ax1.plot(t, n1_turb, color="#c0392b", linewidth=1.8, label="NODE-01 Turbidity (NTU)")
    ax1.plot(t, n2_turb, color="#e67e22", linewidth=1.6, linestyle="--", label="NODE-02 Turbidity (NTU)")
    ax1.axhline(50.0, color="#d4ac0d", linestyle=":", linewidth=1.2, label="Warning >50 NTU")
    ax1.axhline(200.0, color="#922b21", linestyle="-.", linewidth=1.2, label="Critical >200 NTU")
    ax1.set_ylabel("Turbidity (NTU)")
    ax1.set_title("Coupled Post-Flood Silt/Sewage Intrusion and Supply Interruption")
    ax1.grid(True, linestyle="--", alpha=0.4)
    ax1.legend(loc="upper right", fontsize=8, ncol=2)

    ax2_tds = ax2.twinx()
    l1 = ax2.plot(t, n1_ph, color="#1b4f72", linewidth=1.7, label="NODE-01 pH")
    l2 = ax2.plot(t, n3_flow, color="#117864", linewidth=1.5, linestyle="-.", label="NODE-03 Flow (L/min)")
    l3 = ax2_tds.plot(t, n1_tds, color="#7d3c98", linewidth=1.6, linestyle="--", label="NODE-01 TDS (ppm)")
    ax2.axhline(6.5, color="#1b4f72", linestyle=":", linewidth=1.0, alpha=0.7)
    ax2.set_ylim(-0.8, 19.5)
    ax2.set_xlabel("Elapsed Time (s)")
    ax2.set_ylabel("pH / Flow (L/min)")
    ax2_tds.set_ylabel("TDS (ppm)")
    lines = l1 + l2 + l3
    ax2.legend(lines, [ln.get_label() for ln in lines], loc="upper right", fontsize=8, framealpha=0.95)
    ax2.grid(True, linestyle="--", alpha=0.4)
    fig.tight_layout()
    fig.savefig(fig_dir / "fig_coupled_event.png")
    plt.close(fig)


def plot_latency_distribution(latency_csv: Path, summary_json: Path, fig_dir: Path) -> None:
    rows = _read_csv(latency_csv)
    vals = [float(r["latency_ms"]) for r in rows]
    summary = json.loads(summary_json.read_text(encoding="utf-8"))["latency"]

    fig, ax = plt.subplots(figsize=(7.2, 3.6), dpi=300)
    ax.hist(vals, bins=25, color="#2e86c1", edgecolor="white", alpha=0.88)
    ax.axvline(summary["median"], color="#117864", linestyle="--", linewidth=1.6, label=f"Median: {summary['median']:.2f} ms")
    ax.axvline(summary["p95"], color="#c0392b", linestyle="-.", linewidth=1.6, label=f"P95: {summary['p95']:.2f} ms")
    ax.set_xlabel("Processing / Publish Latency (ms)")
    ax.set_ylabel("Message Count")
    ax.set_title(f"End-to-End Message Latency Distribution ({summary['mode'].upper()}, n={summary['count']})")
    ax.grid(True, axis="y", linestyle="--", alpha=0.4)
    ax.legend(loc="upper right")
    fig.tight_layout()
    fig.savefig(fig_dir / "fig_latency_dist.png")
    plt.close(fig)


def plot_batch_sweep(sweep_csv: Path, fig_dir: Path) -> None:
    rows = _read_csv(sweep_csv)
    batch_sizes = [int(r["batch_size"]) for r in rows]
    throughputs = [float(r["throughput_rows_per_sec"]) for r in rows]
    mode = rows[0]["mode"].upper() if rows else "LOCAL"

    fig, ax = plt.subplots(figsize=(7.2, 3.6), dpi=300)
    ax.plot(batch_sizes, throughputs, marker="o", color="#117864", linewidth=2.0)
    for x, y in zip(batch_sizes, throughputs):
        ax.annotate(f"{y:.0f}", (x, y), textcoords="offset points", xytext=(0, 7), ha="center", fontsize=8)
    ax.set_ylim(0, max(throughputs) * 1.15)
    ax.set_xlabel("Replay Batch Size (rows per MQTT array payload)")
    ax.set_ylabel("Flush Throughput (rows/s)")
    ax.set_title(f"Buffer Flush Throughput Across Batch Sizes ({mode})")
    ax.set_xticks(batch_sizes)
    ax.grid(True, linestyle="--", alpha=0.4)
    fig.tight_layout()
    fig.savefig(fig_dir / "fig_batch_sweep.png")
    plt.close(fig)


def main() -> int:
    FIG_DIR.mkdir(parents=True, exist_ok=True)
    plot_buffer_and_event(RESULTS_DIR / "outage_buffer_timeseries.csv", FIG_DIR)
    plot_latency_distribution(
        RESULTS_DIR / "latency_messages.csv",
        RESULTS_DIR / "experiment_summary.json",
        FIG_DIR,
    )
    plot_batch_sweep(RESULTS_DIR / "batch_sweep.csv", FIG_DIR)
    print(f"Saved 4 figures to {FIG_DIR}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
