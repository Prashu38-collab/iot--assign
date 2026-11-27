# 15-Minute Live Demonstration Script (`DEMO_SCRIPT.md`)

**System:** Post-Flood Water Quality Monitoring (Bidur Municipality Wards 1–3, Nuwakot, Nepal)  
**Allocated Time:** 15 minutes total (~10 min live walkthrough + ~5 min Q&A)

---

## Pre-Demo Checklist (2 Minutes Before Slot)
1. Open ThingsBoard in browser on the **Flood Water Quality Operations** dashboard (visible side-by-side with terminal).
2. Confirm `.env` contains valid `TB_HOST`, `TB_PORT=8883`, and `TB_TOKEN_NODE1..3` (never show tokens on screen).
3. Ensure no leftover `.db` queue skews the start:
   ```bash
   cd water_quality_iot
   source .venv/bin/activate
   rm -f edge_buffer.db*
   ```
4. Prepare a second terminal tab in `water_quality_iot/` to inspect SQLite live during the outage:
   ```bash
   watch -n 1 "sqlite3 edge_buffer.db 'SELECT node_id, COUNT(*) AS unsynced FROM telemetry_queue WHERE synced=0 GROUP BY node_id;'"
   ```
   *(If `watch` is unavailable on macOS, run the `sqlite3` query directly during Step 5.)*

---

## Single-Command Startup
Run this single command to launch all 3 virtual ESP32-S3 nodes, SQLite WAL buffering, live keyboard/file commands, and TLS publishing while saving the complete console log:

```bash
python3 -m src.edge_node --scenario manual --log-file evidence/demo_console.log
```

*(For a fully automated scripted replay instead of typing commands live, replace `--scenario manual` with `--scenario demo_full`.)*

---

## Minute-by-Minute Walkthrough

### 0:00 – 1:30 | Problem Context & Architecture (Speaker 1 — Group Leader)
- State the Nepal post-flood problem: cellular backhaul fails precisely when monsoon silt and sewage enter municipal intakes; dropping outage telemetry loses the most critical water-safety evidence.
- Point out the 3 Bidur Municipality (Nuwakot) nodes on the ThingsBoard OpenStreetMap widget (`NODE-01` Ward 1 Trishuli Intake, `NODE-02` Ward 2 Bidur Bazaar, `NODE-03` Ward 3 Battar Supply).

### 1:30 – 3:30 | Step 1–2: Baseline Launch & Live Dashboard (Speaker 2 — Simulator)
- Run the single startup command above.
- **Show in terminal:**
  - `wal=wal max_buffer=3000 batch_size=25`
  - Smooth AR(1) baseline samples: `turb=4–6 NTU`, `pH=7.1–7.3`, `TDS=170–210 ppm`, `temp≈20 °C`, `flow=11–13 L/min`
  - `STATE RECONNECTING -> ONLINE` and `FLUSHED ... remaining_depth=0`.
- **Show in ThingsBoard:** gauges in green safe bands, time-series updating every 2 seconds, all map markers green.

### 3:30 – 6:00 | Step 3–4: Coupled Contamination Event & Hysteresis Alarms (Speaker 2 + Speaker 3)
- In the running terminal, type:
  ```text
  event
  ```
- **Show physical coupling in terminal & charts:**
  - `NODE-01` rises first (`0 s` delay), `NODE-02` peaks highest (`8 s` delay, `1.35x` severity), `NODE-03` follows (`16 s` delay).
  - As `turbidity_ntu` climbs past `50 NTU` and `200 NTU`, `tds_ppm` rises proportionally ($k_{\text{TDS}} = 1.15$), `ph` drops non-linearly toward `6.0–6.2` (floor `5.60`), and `flow_lpm` shows the intake pressure transient.
- **Show ThingsBoard alarms & map:**
  - `High Turbidity` (`WARNING`, `>50 NTU`) fires first, escalating to `Gross Contamination` (`CRITICAL`, `>200 NTU`), `pH Out of Range` (`CRITICAL`, `<6.5`), and `High TDS` (`CRITICAL`, `>500`).
  - Point out map markers turning amber -> red and the Alarms Table updating within seconds.

### 6:00 – 9:00 | Step 5: Simulated Cellular Outage & SQLite Persistence (Speaker 4 — Edge Resilience)
- In the running terminal, type:
  ```text
  outage
  ```
- **Show in terminal:**
  - `STATE ONLINE -> OFFLINE (simulated cellular outage enabled)`
  - `SAMPLE` lines keep advancing cleanly without crashing or blocking; `BUFFERED offline total_buffer_depth=...` increases by 3 rows every 2 seconds.
- **In the second terminal, run SQLite inspection (WAL read while writing!):**
  ```bash
  sqlite3 edge_buffer.db "SELECT COUNT(*) AS unsynced_rows FROM telemetry_queue WHERE synced=0;"
  ```
  Show the count rising (`15`, `24`, `33`...) with original `ts_ms` values preserved.

### 9:00 – 11:30 | Step 6: Reconnect, Batched Replay & Historical Backfill (Speaker 4 + Speaker 3)
- In the running terminal, type:
  ```text
  online
  ```
- **Show in terminal:**
  - `STATE OFFLINE -> RECONNECTING` -> `STATE REPLAYING` -> `FLUSHED node=NODE-01 rows=25 oldest_ts=...` -> `STATE REPLAYING -> ONLINE (buffer drained)`.
- **Show in ThingsBoard:**
  - The gap on the Multi-Parameter Time-Series chart **backfills retroactively** with the original acquisition timestamps (`[{"ts": <epoch_ms>, "values": {...}}]`), not a flat spike at reconnect time!
- *(Optional bonus check, 30 s)* Type `supply_cut NODE-03`, show `flow_lpm=0.0` triggering `Supply Interruption` (`MAJOR`), then `supply_restore NODE-03`, and finally `quit`.

### 11:30 – 15:00 | Step 7: Group Q&A Plan
Each member owns one technical deep-dive if asked by the assessor:
1. **Simulator Lead:** AR(1) stochastic drift vs. independent noise, time-compression factor ($30\times$), $k_{\text{TDS}}=1.15$, non-linear carbonate-buffered pH floor (`5.60`), hydraulic pressure transient.
2. **SQLite / Resilience Lead:** Why WAL mode (`concurrent inspection + crash safety`), write-before-publish invariant, oldest-first FIFO eviction justification for flood monitoring, and `2s–60s` exponential backoff battery trade-off.
3. **MQTT / Transport Lead:** Port `8883` TLS verification, `QoS 1` PUBACK gating before `mark_synced`, client-timestamped array payload `[{"ts": ..., "values": ...}]`, and `AuthError` (RC 4/5) vs. `NetworkError` separation.
4. **ThingsBoard Cloud Lead:** 5-second unsafe-source dashboard layout, hysteresis deadbands (`50/40`, `200/150`, `6.5/6.7`, `500/450`) to eliminate alarm flapping, inactivity timeout (`60 s`), and WQI/webhook extras.
5. **Evaluation & Manuscript Lead:** How latency (mean/median/P95/max over $\ge 200$ messages), delivery ratio, batch-size sweep, recovery time, and alarm delay were measured from real logs, plus honest surrogate-sensor limitations.

