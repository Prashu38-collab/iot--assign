# Post-Flood Water Quality Monitoring Edge Node (ITS67404 Assessment Task 3)

Virtual ESP32-S3 edge gateway implementing physically coupled post-flood water-quality simulation across 3 stations in Bidur Municipality (Wards 1, 2, and 3), Nuwakot, Nepal, with SQLite WAL store-and-forward resilience and MQTT/TLS (port 8883) telemetry replay to ThingsBoard.

---

## Project Structure
```text
water_quality_iot/
  README.md                  5-step install & run guide
  DEMO_SCRIPT.md             15-minute live demonstration & Q&A plan
  APPENDIX_A.md              Individual task allocation table template
  requirements.txt           paho-mqtt and matplotlib
  .env.example               Environment variable template (no tokens committed)
  config.json                Node coordinates, buffer cap, batch size, backoff bounds
  scenarios.json             Scripted event/outage timelines
  schema.sql                 SQLite WAL DDL (telemetry_queue + eviction_log)
  src/
    store.py                 SQLite WAL store-and-forward queue & FIFO eviction
    commands.py              Non-blocking keyboard & command-file control
    simulator.py             AR(1) baselines + coupled rainfall intrusion physics
    publisher.py             paho-mqtt TLS (8883) client, backoff & error classes
    edge_node.py             Main loop: generate -> save -> publish/buffer
  experiments/
    run_experiments.py       Generates real CSV metrics & JSON summary
    plot_results.py          Generates publication figures from real CSVs
  tests/
    test_core.py             Unit tests (WAL, eviction, replay timestamps, hysteresis)
  thingsboard/
    THINGSBOARD_SETUP_GUIDE.md  Click-by-click setup, alarm rules, dashboard & extras
  evidence/
    EVIDENCE_INDEX.md        Console log & screenshot index
  manuscript/                IEEE LaTeX source, bibliography, figures & compiled PDF
```

---

## Install & Run in 5 Steps

### Step 1: Create a virtual environment and install dependencies
```bash
cd water_quality_iot
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### Step 2: Configure ThingsBoard environment variables
Create a local `.env` file (excluded from Git and packaging) from `.env.example`:
```bash
cp .env.example .env
```
Edit `.env` and fill in `TB_HOST` (e.g., `thingsboard.cloud` or `demo.thingsboard.io`), `TB_PORT=8883`, and your three device access tokens (`TB_TOKEN_NODE1`, `TB_TOKEN_NODE2`, `TB_TOKEN_NODE3`) obtained via [`thingsboard/THINGSBOARD_SETUP_GUIDE.md`](thingsboard/THINGSBOARD_SETUP_GUIDE.md).

### Step 3: Verify unit tests and local dry-run
```bash
python3 -m unittest tests/test_core.py -v
python3 -m src.edge_node --dry-run --scenario demo_full --ticks 20 --interval 0.5
```

### Step 4: Run the live ThingsBoard demo (single command)
```bash
python3 -m src.edge_node --scenario demo_full --log-file evidence/demo_console.log
```
Or run in interactive manual mode and type commands (`event`, `outage`, `online`, `supply_cut NODE-03`, `status`, `quit`) directly in the terminal or append them to `live_commands.txt`:
```bash
python3 -m src.edge_node --scenario manual --log-file evidence/manual_console.log
```

### Step 5: Run quantitative experiments & regenerate manuscript figures
```bash
# Local edge-pipeline benchmark (no cloud needed):
python3 experiments/run_experiments.py --mode local
# Live ThingsBoard cloud measurements (requires configured .env):
python3 experiments/run_experiments.py --mode cloud --messages 210
# Plot all figures from the generated CSVs:
python3 experiments/plot_results.py
```

