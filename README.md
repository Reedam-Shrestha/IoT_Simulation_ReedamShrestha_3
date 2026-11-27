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
| Scripted, repeatable scenario and keyboard triggers | `simulator/scenario*.json`, `main.py` |
| SQLite write-ahead store-and-forward, write before publish | `simulator/buffer.py`, `schema.sql` |
| Eviction policy (synced rows first, then oldest unsynced) | `buffer.py` (`_evict_if_full`) |
| MQTT over TLS 8883, QoS 1, PUBACK before marking synced | `simulator/mqtt_client.py` |
| Client-stamped timestamps (epoch ms), array batch replay | `mqtt_client.py` (`_to_msg`, `flush`) |
| Exponential backoff with jitter; auth failure vs network failure logged separately | `mqtt_client.py` |
| Rate-limit aware batch size | `mqtt_client.py` (`set_rate`) |
| Console and file logging of every state transition | `simulator/logger.py` |
| Measurement and analysis tooling (latency, delivery, recovery, alarm delay, cloud counts) | `simulator/analyze_final.py` and the other tools listed below |
| Cross-node breach localisation (optional) | Node-RED flow, `start-node-red.ps1` |

## Folder layout

```
IoT_Simulation_ReedamShrestha_3/
├── simulator/
│   ├── __init__.py
│   ├── main.py               # entry point: scenario, keys, per-node loop
│   ├── generator.py          # sensor and contamination model
│   ├── buffer.py             # SQLite buffer
│   ├── mqtt_client.py        # TLS client, backoff, batched replay
│   ├── logger.py             # console + run log
│   ├── scenario.json         # main demo timeline (runs until q / Ctrl+C)
│   ├── scenario_final.json   # same timeline, duration_s = 780: ends by itself after the last event
│   ├── scenario_alarms.json  # three 400 NTU events for the alarm-delay measurement
│   ├── scenario_evict.json   # 60-row buffer cap and a 120 s outage to show [EVICT]
│   ├── scenario_auth.json    # one node, 45 s, for the invalid-token test
│   ├── test_batch.py         # batch-size sweep against ThingsBoard Cloud
│   ├── archive_run.py        # copy a finished run's evidence into measurements/<label>/
│   ├── analyze_final.py      # latency, delivery, backlog, drain and recovery + Figs. 12 and 16
│   ├── alarm_delay.py        # alarm createdTime vs first breaching SQLite row
│   ├── count_cloud.py        # rows in SQLite vs points stored in ThingsBoard
│   ├── hysteresis_replay.py  # model replay: single threshold vs create/clear pair
│   ├── measure_size.py       # source line counts and size of a full 12,000-row buffer
│   ├── watch_db.py           # live buffer counts (waiting / confirmed) during a run
│   ├── tbapi.py              # small ThingsBoard REST helper used by the tools above
│   └── data/                 # per-node SQLite files (created at run time, git-ignored)
├── logs/                     # run_<date>_<time>.log and latency_<node>.csv
├── measurements/             # archived runs (final/, alarms/, eviction/ ...) and result CSVs
├── tb_export/                # ThingsBoard exports: device profile, rule chain, dashboard JSON
├── schema.sql                # DDL of the edge buffer (same as in buffer.py)
├── start-node-red.ps1        # loads .env, starts Node-RED
├── requirements.txt
├── .env.example              # copy to .env and fill in
└── .gitignore
```

## Requirements

- Python 3.10 or newer
- A ThingsBoard Cloud account (the prototype uses the EU instance, `mqtt.eu.thingsboard.cloud`)
- Optional: `matplotlib` (only for the two figures made by `analyze_final.py`)
- Optional: Node.js and Node-RED for the breach-localisation flow

## Setup

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements.txt
copy .env.example .env      # then edit .env
```

`.env` is git-ignored and must never be committed. Python needs `BROKER`, `TOPIC` and `NODE1` to `NODE3` (device access tokens). A value containing `PASTE` is treated as unset, and that node is skipped at start-up. Further variables:

| Variable | Used by |
|---|---|
| `NODE_TEST` | access token of a spare `node-test` device, for the batch sweep |
| `TB_EMAIL`, `TB_PASSWORD` | tenant login for `alarm_delay.py` and `count_cloud.py` (falls back to `EMAIL` / `PASSWORD`) |
| `TB_URL` (optional) | REST base URL, default is `BROKER` without the leading `mqtt.` |
| Node-RED variables | listed in `.env.example` |

### ThingsBoard configuration

1. **Device profile** `DHARA-Node`: MQTT transport, JSON payload.
2. **Devices** `node1`, `node2`, `node3`, one access token each (see `scenario.json` for site names and coordinates), plus a spare `node-test` device for the dedicated tests:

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

Always run from the project root, as a module (never `python simulator\main.py`):

```powershell
python -m simulator.main                                      # default scenario, runs until q / Ctrl+C
python -m simulator.main --scenario simulator\scenario_final.json   # final 780 s run, ends by itself
python -m simulator.main --no-events                          # keyboard-driven only
python -m simulator.main --scenario simulator\scenario_alarms.json
python -m simulator.main --keep                               # keep existing SQLite files
python -m simulator.main --speed 20                           # change time compression
```

Without `--keep`, each start deletes the node databases and `logs/latency_<node>.csv`, so a run is repeatable. **After every run, archive it before starting the next one:**

```powershell
python -m simulator.archive_run final --scenario simulator\scenario_final.json
```

This copies the newest run log, the latency CSVs, consistent copies of the node databases and the scenario file into `measurements\final\`.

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

`scenario_final.json` is the same timeline with `duration_s = 780`, so the supply cut ends (570 s) and the pH excursion (640 s) both fire and the run stops by itself. Do not press `q` early: a run stopped before 640 s never exercises the last two events.

Sampling is every 5 s, and every 1 s while any value is still beyond its alarm clear level (burst mode). The physics clock runs 10 times faster than wall time (`speed`), and the simulated day starts at 10:00 local time (`start_hour`). Timestamps sent to ThingsBoard are real wall-clock times. Console and ThingsBoard times are local (UTC+5:45); the latency CSVs hold epoch milliseconds.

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
6. Rows per publish are `floor(0.7 * (100 / n_nodes) / 9)`: 2 rows with three nodes, 7 with one (ThingsBoard Cloud free plan, assumed 100 data points/s, 9 keys per row). After each publish the node waits `9m / 23.3 s` (0.77 s for m = 2), counted from the PUBACK, so one two-row publish cycle takes about 1.1 s, or about 1.8 rows/s per node.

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
- `logs/latency_<node>.csv`: one line per confirmed row: `ts_ms, ack_ms, latency_ms, buf_depth, batch_rows`. **Live rows are those with `buf_depth = 0` and `latency_ms` under 10 000.** The first row of every outage also has `buf_depth = 0` but was replayed (its latency is about the outage length), so it must be excluded; `analyze_final.py` does this. Rows with larger `buf_depth` were buffered and give replay delay.
- Each run ends with a `[SUMMARY]` line per node: generated, synced, unsynced, evicted, delivery %.
- `simulator/data/<node>.db`: the SQLite buffers. Inspect with Python (the `sqlite3` command is not installed on Windows by default):

  ```powershell
  python -c "import sqlite3; print(sqlite3.connect('simulator/data/node1.db').execute('SELECT synced, COUNT(*) FROM telemetry_buffer GROUP BY synced').fetchall())"
  ```

  To watch the counts change during a run (outage fill and drain), start a second terminal about 5 s after `main.py` and run `python -m simulator.watch_db node1`.

## Reproducing the experiments

Run each command from the project root and archive the run straight after (`python -m simulator.archive_run <label>`).

| Experiment | Command | Evidence |
|---|---|---|
| Final run: latency, delivery, flush throughput, recovery time (780 s) | `python -m simulator.main --scenario simulator\scenario_final.json`, then `archive_run final`, then `python -m simulator.analyze_final measurements\final` | `measurements\final\results\` (`results.json`, `per_node.csv`, `fig12_buffer_depth.png`, `fig16_latency_hist.png`) |
| Rows generated vs stored in ThingsBoard (data loss) | wait 2 min after the run, then `python -m simulator.count_cloud --db-dir measurements\final` | `measurements\table_xi.csv` |
| Alarm activation delay (12 alarms from three 400 NTU events) | `python -m simulator.main --scenario simulator\scenario_alarms.json`, `archive_run alarms`, then `python -m simulator.alarm_delay --db-dir measurements\alarms` | `measurements\alarm_delay_events.csv`, `alarm_delay_summary.csv` |
| Buffer eviction (60-row cap) | `python -m simulator.main --scenario simulator\scenario_evict.json` with the `node-test` token in `NODE1`, then `archive_run eviction` | `[EVICT]` lines and `[SUMMARY]` in the run log |
| Authentication failure | `$env:NODE1="badtoken"; python -m simulator.main --scenario simulator\scenario_auth.json; Remove-Item Env:NODE1` | `[AUTH FAILURE]` and the 600 s retry line |
| Batch-size sweep | `python -m simulator.test_batch --node node_test` | `measurements\batch_sweep.csv` (summary) and `batch_sweep_raw.csv` |
| Hysteresis replay (model only, no network) | `python -m simulator.hysteresis_replay --step 1` and `--step 10` | console output |
| Source line count and full-buffer size | `python -m simulator.measure_size` | console output |
| Buffer self-test | `python -m simulator.buffer` | console output |
| Generator self-test | `python -m simulator.generator` | console output |

Notes:

- A variable set in the shell overrides `.env`, so the eviction and auth tests can point `NODE1` at a throwaway token. Set it only in that PowerShell window and remove it afterwards (`Remove-Item Env:NODE1`), otherwise the real node1 data goes to the wrong device.
- `test_batch.py` publishes dummy keys `x1` to `x9` and uses the `NODE_TEST` token, so it does not touch the real nodes. Stop the simulator before running it.
- Start the alarm run on devices with no alarms you care about: the generator restarts at baseline, which clears stale alarms in the first seconds, and the first event is at 30 s. If `alarm_delay.py` matches fewer than 10 alarms, repeat the run with another label and pass both folders to `--db-dir`.
- `count_cloud.py` counts `water_temp_c` (present in every row) between the first and last stored `ts_ms` of the archived database, with the end of the window extended by 1 ms so the last row is included. Earlier runs on the same devices do not affect it.

### Results of the final run (17:33, 26 November 2026)

Rows in SQLite and points stored in ThingsBoard match for every node:

| Node | SQLite rows | ThingsBoard points | Lost |
|---|---|---|---|
| node1 | 540 | 540 | 0 |
| node2 | 335 | 335 | 0 |
| node3 | 440 | 440 | 0 |

Latency, backlog, drain rate and recovery time for this run are in `measurements\final\results\results.json`.

## Node-RED (optional)

```powershell
powershell -ExecutionPolicy Bypass -File .\start-node-red.ps1
```

The script loads `.env` into the process, checks that the required values are present (names are printed, never values) and starts Node-RED. The flow polls the ThingsBoard REST API every 10 s and reports which node crossed the turbidity threshold first. The order node2, node1, node3 is an assumption about the network, not a surveyed topology. The webhook node still holds a placeholder URL, so no notifications are sent.

## Limitations

- Simulation only: no sensors, ADC, power system or radio. The outage is a software switch.
- Model coefficients are not calibrated to field data, and time compression distorts event durations.
- Replay speed is capped by the ThingsBoard Cloud free-tier rate and by the wait for each PUBACK (about 1.8 rows/s per node), not by SQLite. The three nodes together use about half of the assumed 100 data points/s.
- 12,000 rows is about 16.7 hours at 5 s sampling, not the 30 days of the Task 2 design. A full buffer is about 1 MiB on disk (`measure_size.py`).
- Eviction deletes the oldest unsynced rows, so an outage longer than the buffer loses the onset of an event. Task 2's thinning policy is not implemented.
- `synchronous=NORMAL` can lose the latest commits on sudden power loss.
- A lost PUBACK can make QoS 1 send a row twice; ThingsBoard keys telemetry by device, key and timestamp, so a repeat overwrites the same point.
- Alarm clear times shown in ThingsBoard during a replay are the processing time, not the data time, so alarm durations measured over a replay are longer than in data time.
- Tokens are plain access tokens in `.env`. No SQLite encryption, rotation, certificate pinning or role-based access.
- The five parameters are surrogate indicators. Normal readings do not mean the water is safe to drink.

## Security notes

- Never commit `.env` or paste device tokens into screenshots, logs or the manuscript.
- If a token ever reaches git history, rotate it in ThingsBoard.