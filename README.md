# DHARA: Offline-Resilient Water Quality Simulator

ITS67404 Internet of Things, Assessment Task 3 (September 2026 semester)
Group <No.>: Pasang Ghale (0372606), Reedam Shrestha (0371790), Nikita Maharjan (0371795), Bigyan Kiran Khatri (0372302)

A Python virtual edge node for the DHARA post-flood water quality monitoring system. Three simulated nodes (Bidur, Trishuli, Uttargaya) generate physically coupled pH, turbidity, TDS, temperature and flow telemetry, write every reading to a local SQLite buffer first, and forward it over MQTT/TLS to ThingsBoard Cloud. If the link drops, readings keep accumulating and are replayed in order with their original acquisition timestamps once the link returns.

```
generator.py  ->  buffer.py (SQLite, WAL)  ->  mqtt_client.py (MQTT/TLS 8883, QoS 1)  ->  ThingsBoard Cloud
 sensor model      source of truth              batching, backoff, rate limit              rule chain, alarms, dashboard
                                                                                            \-> Node-RED (optional)
```

## What is implemented

| Requirement | Where |
|---|---|
| Five coupled parameters plus latitude/longitude | `simulator/generator.py` |
| Rainfall-style intrusion: fast rise, peak, exponential washout; turbidity, TDS, pH and flow move together | `generator.py` (`ramp_decay`, `start_intrusion`) |
| Scripted, repeatable scenario and keyboard triggers | `simulator/scenario.json`, `main.py` |
| SQLite write-ahead store-and-forward, write before publish | `simulator/buffer.py`, `schema.sql` |
| Eviction policy (synced rows first, then oldest unsynced) | `buffer.py` (`_evict_if_full`) |
| MQTT over TLS 8883, QoS 1, PUBACK before marking synced | `simulator/mqtt_client.py` |
| Client-stamped timestamps (epoch ms), array batch replay | `mqtt_client.py` (`_to_msg`, `flush`) |
| Exponential backoff with jitter; auth failure vs network failure logged separately | `mqtt_client.py` |
| Rate-limit aware batch size | `mqtt_client.py` (`set_rate`) |
| Console and file logging of every state transition | `simulator/logger.py` |
| Cross-node breach localisation (optional) | Node-RED flow, `start-node-red.ps1` |

## Folder layout

```
IoT_Simulation_ReedamShrestha_3/
├── simulator/
│   ├── __init__.py
│   ├── main.py             # entry point: scenario, keys, per-node loop
│   ├── generator.py        # sensor and contamination model
│   ├── buffer.py           # SQLite buffer
│   ├── mqtt_client.py      # TLS client, backoff, batched replay
│   ├── logger.py           # console + run log
│   ├── scenario.json       # main demo timeline
│   ├── scenario_alarms.json  # three 400 NTU events for the alarm-delay measurement
│   ├── scenario_evict.json   # small buffer cap to show [EVICT]
│   ├── test_batch.py       # batch-size sweep against ThingsBoard Cloud
│   └── data/               # per-node SQLite files (created at run time, git-ignored)
├── logs/                   # run_<date>_<time>.log and latency_<node>.csv
├── measurements/           # analysis scripts and extracted results for the report
├── tb_export/              # ThingsBoard exports: device profile, rule chain, dashboard JSON
├── schema.sql              # DDL of the edge buffer (same as in buffer.py)
├── start-node-red.ps1      # loads .env, starts Node-RED
├── requirements.txt
├── .env.example            # copy to .env and fill in
└── .gitignore
```

## Requirements

- Python 3.10 or newer
- A ThingsBoard Cloud account (the prototype uses the EU instance, `mqtt.eu.thingsboard.cloud`)
- Optional: Node.js and Node-RED for the breach-localisation flow

## Setup

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements.txt
copy .env.example .env      # then edit .env
```

`.env` is git-ignored and must never be committed. Python needs `BROKER`, `TOPIC` and `NODE1` to `NODE3` (device access tokens). Node-RED additionally needs the variables listed in `.env.example`. A value containing `PASTE` is treated as unset, and that node is skipped at start-up.

### ThingsBoard configuration

1. **Device profile** `DHARA-Node`: MQTT transport, JSON payload.
2. **Devices** `node1`, `node2`, `node3`, one access token each (see `scenario.json` for site names and coordinates):

   | Node | Site | Latitude | Longitude |
   |---|---|---|---|
   | node1 | Bidur tap | 27.9124 | 85.1582 |
   | node2 | Trishuli tanker point | 27.9167 | 85.1500 |
   | node3 | Uttargaya reservoir | 28.0250 | 85.2000 |

3. **Inactivity timeout**: 30 s (`inactivityTimeout`, 30000 ms) to detect node loss.
4. **Alarm rules** (device profile), each with a hysteresis gap between create and clear:

   | Alarm | Severity | Create | Clear |
   |---|---|---|---|
   | High Turbidity | Warning | turbidity_ntu > 50 | turbidity_ntu < 40 |
   | Gross Contamination | Critical | turbidity_ntu > 200 | turbidity_ntu < 150 |
   | pH Out of Range | Critical | ph < 6.5 or ph > 8.5 | 6.7 <= ph <= 8.3 |
   | High TDS | Critical | tds_ppm > 500 | tds_ppm < 450 |
   | Supply Interruption | Major | flow_lpm == 0 for 60 s | flow_lpm > 0 |
   | Node Inactive | Critical | inactivity timeout exceeded | telemetry resumes |

5. **Rule chain** computes a derived `WQI` key (higher is better, 100 is ideal): `WQI = 0.4*qN + 0.3*qpH + 0.3*qS` with piecewise-linear sub-indices (turbidity 100 up to 5 NTU, 50 at 50 NTU, 0 from 200 NTU; pH 100 in 6.8 to 7.6, 0 at 6.0 and 8.4; TDS 100 up to 250 ppm, 50 at 500 ppm, 0 above 1000 ppm). It is used for ranking and trends only. Alerts come from the alarm rules.
6. **Dashboard**: import the dashboard JSON from `tb_export/`. Fleet Overview (map, node status, fleet gauges, alarms) drills down to Node Details (pH, turbidity and TDS gauges, multi-parameter chart, temperature and flow chart, WQI, edge buffer depth, alarms).

## Running

Always run from the project root, as a module:

```powershell
python -m simulator.main                                      # default scenario, runs until q / Ctrl+C
python -m simulator.main --no-events                          # keyboard-driven only
python -m simulator.main --scenario simulator\scenario_alarms.json
python -m simulator.main --keep                               # keep existing SQLite files
python -m simulator.main --speed 20                           # change time compression
```

Without `--keep`, each start deletes the node databases and `logs/latency_<node>.csv`, so a run is repeatable. Copy anything you want to keep into `measurements/` before starting the next run.

### Keyboard controls (Windows: no Enter needed)

| Key | Action |
|---|---|
| `1` `2` `3` | select node |
| `i` | silt/sewage intrusion on the selected node |
| `p` | alkaline pH excursion on the selected node |
| `s` | supply cut on/off on the selected node |
| `o` | link outage on/off, all nodes |
| `n` | link outage on/off, selected node |
| `q` | quit (buffer is drained first if the link is up) |

On Linux/macOS type the letter and press Enter.

### Default scenario (`scenario.json`, wall-clock seconds)

| t (s) | Node | Event |
|---|---|---|
| 60 | node1 | Intrusion, peak 400 NTU |
| 75 | node3 | Intrusion, peak 160 NTU |
| 200 to 320 | all | Simulated link outage |
| 380 | node2 | Silent ingress, peak 120 NTU, flow unchanged |
| 450 to 570 | node3 | Supply cut |
| 640 | node3 | pH excursion, +1.8 |

Sampling is every 5 s, and every 1 s while any value is still beyond its alarm clear level (burst mode). The physics clock runs 10 times faster than wall time (`speed`), and the simulated day starts at 10:00 local time (`start_hour`). Timestamps sent to ThingsBoard are real wall-clock times.

## Model summary

One hidden event drives all coupled parameters at different speeds:

- **Turbidity** rises linearly over `rise_s` (180 s) and washes out exponentially with `tau_s` (1800 s).
- **TDS** rises by `K_TDS = 1.0` ppm per excess NTU and washes out 1.6 times slower (dissolved load persists).
- **pH** follows the event through a 600 s first-order lag and saturates at a floor of 6.2 (carbonate buffering).
- **Flow** gets a +25 % pressure transient decaying with a 200 s time constant (`surge: 0` gives a silent ingress).
- **Temperature** is a diurnal sine plus correlated noise. **Noise** on every channel is Ornstein-Uhlenbeck plus a small white term.
- **Supply cut**: flow is 0, pH/turbidity/TDS are withheld (stored as NULL and left out of the payload), events freeze, burst mode is off.

All coefficients are engineering assumptions, not calibrated to field data.

## Store-and-forward behaviour

1. Reading generated, inserted into SQLite (`synced = 0`) and committed.
2. If connected and the rate limit allows, the oldest unsynced rows are published as one QoS 1 array `[{"ts": <epoch ms>, "values": {...}}, ...]`.
3. Only after the PUBACK (timeout 10 s) are the rows marked `synced = 1`. If no PUBACK arrives, the MQTT client object is replaced and the batch is halved, and the rows are re-sent from SQLite.
4. Buffer cap is 12,000 rows (`buffer_max_rows`). When full: delete synced rows first, then the oldest unsynced rows, logged as `[EVICT]`.
5. Reconnect backoff is 2 s doubling to 60 s with 0.5 to 1.0 jitter. A bad token (return code 4 or 5) is logged as `[AUTH FAILURE]` and retried every 600 s.
6. Rows per publish are `floor(0.7 * (100 / n_nodes) / 9)`: 2 rows with three nodes, 7 with one (ThingsBoard Cloud free plan, assumed 100 data points/s, 9 keys per row).

Payload example:

```json
[{"ts": 1794614400000, "values": {"ph": 7.12, "turbidity_ntu": 2.4, "tds_ppm": 182,
  "water_temp_c": 20.3, "flow_lpm": 12.4, "latitude": 27.9124, "longitude": 85.1582,
  "rssi": -85, "buf_depth": 0}}]
```

`buf_depth` is stored with the row (the backlog when it was acquired), so a replayed row shows the buffer depth it had at the time, which gives a true depth-over-time curve in ThingsBoard.

### Console tags

`[START]` `[KEYS]` `[RATE]` `[EVENT]` `[LIVE]` `[OFFLINE]` `[OUTAGE]` `[RECONNECTING]` `[ONLINE]` `[FLUSHING]` `[FLUSHED]` `[NETWORK]` `[AUTH FAILURE]` `[EVICT]` `[SUMMARY]` `[STOP]`

Every reading line shows the node, the five values and the current buffer depth. `[FLUSHED]` reports rows replayed and rows per second.

## Outputs and measurements

- `logs/run_<date>_<time>.log`: full console log of a run.
- `logs/latency_<node>.csv`: one line per confirmed row: `ts_ms, ack_ms, latency_ms, buf_depth, batch_rows`. Rows with `buf_depth = 0` were sent live and are used for end-to-end latency (acquisition to PUBACK). Rows with larger values were buffered and give replay delay.
- Each run ends with a `[SUMMARY]` line per node: generated, synced, unsynced, evicted, delivery %.
- `simulator/data/<node>.db`: the SQLite buffers. Inspect with:

  ```powershell
  sqlite3 simulator\data\node1.db "SELECT synced, COUNT(*) FROM telemetry_buffer GROUP BY synced;"
  ```

## Reproducing the experiments

| Experiment | Command |
|---|---|
| Main demo and latency, delivery, flush throughput, recovery time | `python -m simulator.main`, then Ctrl+C after about 13 minutes |
| Alarm activation delay (12 alarms from three 400 NTU events) | `python -m simulator.main --scenario simulator\scenario_alarms.json` |
| Buffer eviction | `python -m simulator.main --scenario simulator\scenario_evict.json` |
| Authentication failure | `$env:NODE1="badtoken"; python -m simulator.main` (a variable set in the shell overrides `.env`) |
| Batch-size sweep | `python -m simulator.test_batch` (results in `measurements/batch_sweep.csv`) |
| Buffer self-test | `python -m simulator.buffer` |
| Generator self-test | `python -m simulator.generator` |

`test_batch.py` publishes historical data. Use a dedicated test device (`NODE_TEST` in `.env`) so it does not pollute `node1`.

## Node-RED (optional)

```powershell
powershell -ExecutionPolicy Bypass -File .\start-node-red.ps1
```

The script loads `.env` into the process, checks that the required values are present (names are printed, never values) and starts Node-RED. The flow polls the ThingsBoard REST API every 10 s and reports which node crossed the turbidity threshold first. The order node2, node1, node3 is an assumption about the network, not a surveyed topology. The webhook node still holds a placeholder URL, so no notifications are sent.

## Limitations

- Simulation only: no sensors, ADC, power system or radio. The outage is a software switch.
- Model coefficients are not calibrated to field data, and time compression distorts event durations.
- Replay speed is capped by the ThingsBoard Cloud free-tier rate (about 1.4 to 1.7 rows/s per node), not by SQLite.
- 12,000 rows is about 16.7 hours at 5 s sampling, not the 30 days of the Task 2 design.
- `synchronous=NORMAL` can lose the latest commits on sudden power loss.
- Tokens are plain access tokens in `.env`. No SQLite encryption, rotation, certificate pinning or role-based access.
- The five parameters are surrogate indicators. Normal readings do not mean the water is safe to drink.

## Security notes

- Never commit `.env` or paste device tokens into screenshots, logs or the manuscript.
- If a token ever reaches git history, rotate it in ThingsBoard.