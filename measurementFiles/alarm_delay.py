"""alarm_delay.py - alarm activation delay = ThingsBoard alarm createdTime minus the time of the
first stored row (SQLite ts_ms) that crossed the create threshold.

    python -m measurementFiles.alarm_delay --db-dir measurements/alarms
    python -m measurementFiles.alarm_delay --db-dir measurements/alarms measurements/alarms2   # several runs

Needs TB_EMAIL / TB_PASSWORD in .env. Writes measurements/alarm_delay_events.csv and
measurements/alarm_delay_summary.csv (Table IX layout). Supply Interruption is reported
separately (it waits 60 s by design). Node Inactive is not handled here.
"""
import argparse
import csv
import json
import os
import sqlite3
import statistics as st

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

CONDITIONS = {
    "High Turbidity": lambda r: r["turbidity_ntu"] is not None and r["turbidity_ntu"] > 50,
    "Gross Contamination": lambda r: r["turbidity_ntu"] is not None and r["turbidity_ntu"] > 200,
    "High TDS": lambda r: r["tds_ppm"] is not None and r["tds_ppm"] > 500,
    "pH Out of Range": lambda r: r["ph"] is not None and (r["ph"] < 6.5 or r["ph"] > 8.5),
    "Supply Interruption": lambda r: r["flow_lpm"] == 0,
}
SUPPLY_WAIT_S = 60


def load_rows(db):
    c = sqlite3.connect(db)
    c.row_factory = sqlite3.Row
    rows = [dict(r) for r in c.execute(
        "SELECT ts_ms, ph, turbidity_ntu, tds_ppm, flow_lpm FROM telemetry_buffer ORDER BY ts_ms")]
    c.close()
    return rows


def match(run, node, rows, alarms):
    """pair each alarm created inside this run's window with its first breaching row"""
    lo, hi = rows[0]["ts_ms"] - 5_000, rows[-1]["ts_ms"] + 120_000
    mine = sorted((a for a in alarms if lo <= a["createdTime"] <= hi and a["type"] in CONDITIONS),
                  key=lambda a: a["createdTime"])
    out, last_clear = [], {}
    for a in mine:
        cond = CONDITIONS[a["type"]]
        start = max(lo, last_clear.get(a["type"], 0))
        breach = next((r["ts_ms"] for r in rows if r["ts_ms"] >= start and cond(r)), None)
        delay = None if breach is None else (a["createdTime"] - breach) / 1000
        out.append(dict(run=run, node=node, alarm=a["type"], severity=a.get("severity"),
                        breach_ts=breach, created_ts=a["createdTime"],
                        delay_s=None if delay is None else round(delay, 2),
                        delay_after_60s=None if (delay is None or a["type"] != "Supply Interruption")
                        else round(delay - SUPPLY_WAIT_S, 2)))
        if a.get("clearTs"):
            last_clear[a["type"]] = a["clearTs"]
    return out


def summarise(events):
    def row(label, es):
        d = [e["delay_s"] for e in es if e["delay_s"] is not None]
        return [label, len(d)] + ([round(st.mean(d), 2), min(d), max(d)] if d else ["", "", ""])
    thr = [e for e in events if e["alarm"] != "Supply Interruption"]
    by = lambda *t: [e for e in thr if e["alarm"] in t]
    return [row("High Turbidity", by("High Turbidity")),
            row("Gross Contamination", by("Gross Contamination")),
            row("pH / High TDS", by("pH Out of Range", "High TDS")),
            row("All threshold alarms", thr)]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--db-dir", nargs="+", required=True)
    ap.add_argument("--alarms-json", help="offline: read alarms {node: [alarm,...]} from this file")
    ap.add_argument("--save-alarms", help="save the downloaded alarms to this file")
    a = ap.parse_args()

    if a.alarms_json:
        alarms = json.load(open(a.alarms_json))
    else:
        from measurementFiles.tbapi import TB
        tb = TB()
        alarms = {n: tb.alarms(tb.device_id(n)) for n in ("node1", "node2", "node3")}
        if a.save_alarms:
            json.dump(alarms, open(a.save_alarms, "w"))

    events = []
    for d in a.db_dir:
        for n in ("node1", "node2", "node3"):
            db = os.path.join(d, n + ".db")
            if os.path.exists(db):
                rows = load_rows(db)
                if rows:
                    events += match(os.path.basename(os.path.normpath(d)), n, rows, alarms.get(n, []))
    os.makedirs(os.path.join(ROOT, "measurements"), exist_ok=True)
    ev_path = os.path.join(ROOT, "measurements", "alarm_delay_events.csv")
    with open(ev_path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["run", "node", "alarm", "severity", "breach_ts",
                                          "created_ts", "delay_s", "delay_after_60s"])
        w.writeheader(); w.writerows(events)
    summ = summarise(events)
    with open(os.path.join(ROOT, "measurements", "alarm_delay_summary.csv"), "w", newline="") as f:
        w = csv.writer(f); w.writerow(["alarm", "events", "mean_s", "min_s", "max_s"]); w.writerows(summ)

    print(f"{'node':6} {'alarm':22} {'severity':9} {'delay (s)':>9}")
    for e in events:
        print(f"{e['node']:6} {e['alarm']:22} {str(e['severity']):9} {str(e['delay_s']):>9}"
              + (f"   (minus 60 s wait: {e['delay_after_60s']})" if e["delay_after_60s"] is not None else ""))
    print("\nTable IX")
    for r in summ:
        print("  ", r)
    n_all = summ[-1][1]
    if n_all < 10:
        print(f"\nonly {n_all} threshold alarms matched: need >= 10. Rerun the alarm scenario "
              "(archive as another label) and pass both folders to --db-dir.")
    unmatched = [e for e in events if e["delay_s"] is None or e["delay_s"] < 0 or e["delay_s"] > 30]
    if unmatched:
        print("CHECK these (no breach row, negative or > 30 s delay):", unmatched)


if __name__ == "__main__":
    main()
