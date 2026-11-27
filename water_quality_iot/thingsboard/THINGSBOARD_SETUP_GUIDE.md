# ThingsBoard Cloud Setup Guide (Click-by-Click)

Follow these exact steps in **ThingsBoard Cloud** (`https://thingsboard.cloud`) or **ThingsBoard Demo/CE** (`https://demo.thingsboard.io`).

---

## C.1 Device Profile, Three Devices & Access Tokens

1. **Create the Device Profile (`WaterQualityVirtualNode`)**
   - Left sidebar → **Profiles → Device profiles → `+` → Create new device profile**.
   - **Details tab:**
     - Name: `WaterQualityVirtualNode`
     - Default rule chain: `Root Rule Chain`
     - Default queue: `Main`
     - Click **Next**.
   - **Transport configuration tab:**
     - Transport type: **MQTT**
     - Device telemetry topic filter: `v1/devices/me/telemetry`
     - Device attributes topic filter: `v1/devices/me/attributes`
     - Payload type: **JSON**
     - Click **Add** (or proceed to **Alarm rules** below).

2. **Create the 3 Virtual ESP32-S3 Devices**
   - Left sidebar → **Entities → Devices → `+` → Add new device**.
   - Create all three using **Device profile = `WaterQualityVirtualNode`**:
     1. Name: `NODE-01` | Label: `Bidur Ward 1 (Trishuli Intake)`
     2. Name: `NODE-02` | Label: `Bidur Ward 2 (Bidur Bazaar Station)`
     3. Name: `NODE-03` | Label: `Bidur Ward 3 (Battar Supply Station)`

3. **Set Inactivity Timeout per Device (for `Node Inactive` alarm)**
   - Open each device → **Attributes → Server attributes → `+` Add attribute**:
     - Key: `inactivityTimeout` | Value type: **Integer** | Value: `60000` (60 seconds in milliseconds).

4. **Copy Access Tokens into `.env`**
   - Open each device → **Details → Copy access token** (or **Manage credentials → Access token**).
   - Put them in `water_quality_iot/.env` (never commit `.env` or hard-code tokens):
     ```env
     TB_HOST=thingsboard.cloud
     TB_PORT=8883
     TB_CA_CERT=
     TB_TOKEN_NODE1=<paste NODE-01 token>
     TB_TOKEN_NODE2=<paste NODE-02 token>
     TB_TOKEN_NODE3=<paste NODE-03 token>
     ```

---

## C.2 Required Alarm Rules with Hysteresis

Open **Profiles → Device profiles → `WaterQualityVirtualNode` → Edit (pencil icon) → Alarm rules → `+ Add alarm rule`**.  
Add all **6 rules** below with exact create and clear conditions:

| # | Alarm Type | Severity | Create Condition (`Add key filter`) | Clear Condition (`Add clear condition`) |
|---|---|---|---|---|
| 1 | `High Turbidity` | **Warning** | Telemetry `turbidity_ntu` **greater than** `50` | Telemetry `turbidity_ntu` **less than** `40` |
| 2 | `Gross Contamination` | **Critical** | Telemetry `turbidity_ntu` **greater than** `200` | Telemetry `turbidity_ntu` **less than** `150` |
| 3 | `pH Out of Range` | **Critical** | Operation **OR**: Telemetry `ph` **less than** `6.5` **OR** Telemetry `ph` **greater than** `8.5` | Operation **AND**: Telemetry `ph` **greater or equal** `6.7` **AND** Telemetry `ph` **less or equal** `8.3` |
| 4 | `High TDS` | **Critical** | Telemetry `tds_ppm` **greater than** `500` | Telemetry `tds_ppm` **less than** `450` |
| 5 | `Supply Interruption` | **Major** | Telemetry `flow_lpm` **equal** `0` with Condition type = **For Duration** `10` seconds | Telemetry `flow_lpm` **greater than** `0` |
| 6 | `Node Inactive` | **Critical** | Attribute/Boolean `active` **equal** `false` *(or use Rule Chain `INACTIVITY_EVENT` → `Create Alarm` type `Node Inactive`)* | Attribute/Boolean `active` **equal** `true` *(or Rule Chain `ACTIVITY_EVENT` → `Clear Alarm` type `Node Inactive`)* |

> **Tip for Rule #6 (`Node Inactive`):** ThingsBoard automatically updates the server attribute `active` (`true`/`false`) when `inactivityTimeout` expires. Using Server Attribute `active == false` to create and `active == true` to clear works directly inside Device Profile Alarm Rules with zero extra scripting!

---

## C.3 Operator Dashboard ("5-Second Unsafe Source" Layout)

Go to **Dashboards → `+` → Create new dashboard** → Name: `Nepal Post-Flood Water Quality Operations`.  
Create an **Entity alias** named `AllWaterNodes`:
- Filter type: **Device type** → Device profile: `WaterQualityVirtualNode` (resolves all 3 nodes).
Create a second **Entity alias** named `SelectedNode`:
- Filter type: **Single entity** → Device: `NODE-01` (or **Entity from dashboard state** if implementing drill-down C.4).

Arrange the **8 required widgets** in 3 operational tiers so a duty officer answers *"which source is unsafe right now?"* in under 5 seconds:

1. **Row 1 Left (4 cols): Node Map (`OpenStreetMap`)**
   - Widget: **Maps → OpenStreetMap** | Datasource: `AllWaterNodes`
   - Latitude key: `latitude`, Longitude key: `longitude`
   - Marker colour / icon function: colour by active alarm severity (`CRITICAL` = red, `MAJOR` = orange, `WARNING` = yellow, normal = green).
   - Tooltip: `${entityLabel} — Turbidity: ${turbidity_ntu} NTU | pH: ${ph} | TDS: ${tds_ppm} ppm`.
2. **Row 1 Middle (4 cols): Alarms Table (`Alarms table`)**
   - Widget: **Alarm widgets → Alarms table** | Datasource: `AllWaterNodes`
   - Alarm status filter: **Active & Cleared** (so hysteresis clear timestamps and duration are visible).
   - Columns: `Created time`, `Originator`, `Type`, `Severity`, `Status`, `Duration`.
3. **Row 1 Right (4 cols): Node Status (`Entities table`)**
   - Widget: **Tables → Entities table** | Datasource: `AllWaterNodes`
   - Columns: `Label`, `lastActivityTime` (Last activity), `rssi_dbm` (Cellular RSSI dBm), `buffer_depth` (SQLite unsynced rows), `active` (Online state).
4. **Row 2 (3 Gauges, 4 cols each, bound to `SelectedNode`):**
   - **pH Gauge** (`Analogue gauges → Radial gauge`): key `ph`, min `4`, max `10`, colour ranges: `<6.5` red, `6.5–8.5` green, `>8.5` red.
   - **Turbidity Gauge** (`Analogue gauges → Radial gauge`): key `turbidity_ntu`, min `0`, max `800`, segmented ticks/bands at `5` (WHO limit), `50` (Warning), `200` (Critical).
   - **TDS Digital Gauge** (`Digital gauges → Simple gauge`): key `tds_ppm`, min `0`, max `1200`, colour thresholds at `500` (amber/critical) and `1000` ppm (dark red).
5. **Row 3 (2 Time-Series Charts, 6 cols each, bound to `AllWaterNodes`, time window = Last 15 minutes):**
   - **Multi-parameter Time-Series** (`Charts → Time series chart`): keys `turbidity_ntu` (left Y-axis), `tds_ppm` (left or second Y-axis), `ph` (right Y-axis). Shows the intrusion curve and backfilled outage gap.
   - **Temperature & Flow Chart** (`Charts → Time series chart`): keys `water_temp_c` (left Y-axis), `flow_lpm` (right Y-axis). Shows diurnal temp and `flow_lpm = 0` supply cuts.

---

## C.4 Optional Top-Band Extensions

1. **Server-Side Water Quality Index (WQI) Rule Node**
   - Open **Rule chains → Root Rule Chain** (or clone as `WaterQuality_WQI_RuleChain` and set as profile Default Rule Chain).
   - Insert a **Transformation → Script (TBEL)** node after `Save Timeseries` (or before `Save Timeseries` on `Post telemetry` link):
     ```javascript
     // Weighted sub-index WQI (0 = clean, 100 = severe) stored as derived telemetry key
     var turbScore = Math.min(100, (msg.turbidity_ntu / 200.0) * 100.0);
     var tdsScore = Math.min(100, (msg.tds_ppm / 500.0) * 100.0);
     var phScore = Math.min(100, (Math.abs(msg.ph - 7.2) / 1.5) * 100.0);
     msg.wqi_risk = Math.round((0.5 * turbScore + 0.3 * tdsScore + 0.2 * phScore) * 10.0) / 10.0;
     return {msg: msg, metadata: metadata, msgType: msgType};
     ```
   - Connect back to **Save Timeseries** so `wqi_risk` is persisted alongside raw keys.

2. **Webhook / Email Notification on Critical Alarm**
   - From the `Device Profile` node's **Alarm Created** relation → connect to **Filter → Script (TBEL)**:
     ```javascript
     return msg.severity === 'CRITICAL';
     ```
   - Connect `True` → **External → REST API Call** (pointing to your Discord/Slack/webhook URL or `https://webhook.site/...`) or **Send Email**.

3. **Dashboard State Navigation (Fleet Map → Node Detail Drill-Down)**
   - Add a second dashboard state named `node_detail` containing the 3 gauges + single-node time-series bound to alias `SelectedNode` (**Entity from dashboard state**).
   - On the main `default` state's **Node Map** widget → **Actions → On marker click → Navigate to new dashboard state (`node_detail`)**, checking **Set entity from widget**.

---

## C.5 Export Configurations into `thingsboard/`
Once verified in ThingsBoard, export all three JSON artifacts and save them in `water_quality_iot/thingsboard/`:
1. **Device Profile:** Profiles → Device profiles → `WaterQualityVirtualNode` → **Export device profile** → save as `thingsboard/device_profile.json`.
2. **Rule Chain:** Rule chains → `Root Rule Chain` (or custom WQI chain) → **Export rule chain** → save as `thingsboard/rule_chain.json`.
3. **Dashboard:** Dashboards → `Nepal Post-Flood Water Quality Operations` → **Export dashboard** → save as `thingsboard/dashboard.json`.
*(Verify none of the JSON exports contain access tokens, passwords, or webhook secrets before zipping.)*

