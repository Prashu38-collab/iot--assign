# Evidence & Screenshot Index

All artifacts in `evidence/` must come from **real executed runs** of this codebase and your live ThingsBoard dashboard. Do not reuse legacy screenshots or fabricate logs.

## 1. Console Logs (Generated Automatically)
| File | Command Used | What It Proves |
|---|---|---|
| `evidence/demo_console.log` | `python3 -m src.edge_node --scenario demo_full --log-file evidence/demo_console.log` | End-to-end live run: `ONLINE` -> intrusion -> `OFFLINE` buffering -> `RECONNECTING` -> `REPLAYING` -> `ONLINE` |
| `evidence/dryrun_console.log` | `python3 -m src.edge_node --dry-run --scenario demo_full --log-file evidence/dryrun_console.log` | Verified local store-and-forward run without cloud dependency |

## 2. ThingsBoard Screenshots (Capture to `evidence/screenshots/`)
| Filename | What to Capture | Rubric / Brief Link |
|---|---|---|
| `tb_01_device_profile.png` | `WaterQualityVirtualNode` profile showing MQTT/JSON transport | C.1 Device Provisioning |
| `tb_02_alarm_rules.png` | All 6 hysteresis alarm rules configured in Device Profile | C.3 Alarm Rules & Hysteresis |
| `tb_03_devices_list.png` | `NODE-01`, `NODE-02`, `NODE-03` online (mask tokens!) | C.1 Three Nodes |
| `tb_04_dashboard_baseline.png` | Full dashboard during clean baseline (green gauges & map) | C.2 5-Second Operational Layout |
| `tb_05_dashboard_event.png` | Dashboard during contamination spike (Warning -> Critical, map red) | D.3–D.4 Event & Alarm Escalation |
| `tb_06_alarms_table.png` | Alarms table showing both ACTIVE and CLEARED rows with durations | C.3 & Manuscript 8.2 |
| `tb_07_outage_sqlite_terminal.png` | Terminal showing `OFFLINE` + growing SQLite `unsynced` count | B.3 & D.5 Outage Resilience |
| `tb_08_backfill_timeseries.png` | Multi-parameter chart after reconnect with historical gap backfilled | B.4 & D.6 Timestamp Preservation |
| `tb_09_wqi_rule_chain.png` | Optional Rule Chain WQI node / webhook flow | C.4 Optional Extensions |

