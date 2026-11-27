"""count_cloud.py - Table XI: rows generated (SQLite) vs points stored in ThingsBoard.

    python -m measurementFiles.count_cloud --db-dir measurements/final

Counts water_temp_c (present in EVERY row; pH/turbidity/TDS are absent while supply is cut)
inside [min ts_ms, max ts_ms] of the archived database, so earlier runs on the same devices
do not matter. Wait ~2 minutes after the run before counting. Needs TB_EMAIL / TB_PASSWORD.
"""
import argparse
import csv
import os
import sqlite3

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def compare(db_ts, tb_ts):
    lost = sorted(set(db_ts) - set(tb_ts))
    extra = sorted(set(tb_ts) - set(db_ts))
    return lost, extra


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--db-dir", required=True)
    ap.add_argument("--key", default="water_temp_c")
    a = ap.parse_args()
    from measurementFiles.tbapi import TB
    tb = TB()
    out = []
    for n in ("node1", "node2", "node3"):
        db = os.path.join(a.db_dir, n + ".db")
        if not os.path.exists(db):
            continue
        c = sqlite3.connect(db)
        ts = [r[0] for r in c.execute("SELECT ts_ms FROM telemetry_buffer ORDER BY ts_ms")]
        c.close()
        pts = tb.timeseries(tb.device_id(n), a.key, ts[0], ts[-1])
        tb_ts = [int(p["ts"]) for p in pts]
        lost, extra = compare(ts, tb_ts)
        out.append([n, len(ts), len(set(tb_ts)), len(lost), round(100 * len(lost) / len(ts), 3)])
        print(f"{n}: sqlite {len(ts)}  thingsboard {len(set(tb_ts))}  lost {len(lost)}  extra {len(extra)}")
        if lost:
            print("   first missing ts_ms:", lost[:10])
    os.makedirs(os.path.join(ROOT, "measurements"), exist_ok=True)
    with open(os.path.join(ROOT, "measurements", "table_xi.csv"), "w", newline="") as f:
        w = csv.writer(f); w.writerow(["node", "sqlite_rows", "tb_points", "lost", "loss_pct"]); w.writerows(out)
    tot, tbp = sum(r[1] for r in out), sum(r[2] for r in out)
    print(f"total: sqlite {tot}  thingsboard {tbp}  lost {tot - tbp}  ({100 * (tot - tbp) / tot:.3f} %)")


if __name__ == "__main__":
    main()
