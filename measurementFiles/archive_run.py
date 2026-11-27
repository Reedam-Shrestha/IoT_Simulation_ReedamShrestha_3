"""archive_run.py - copy the evidence of one run into measurements/<label>/ BEFORE the next run.
main.py deletes the SQLite files and latency CSVs at the start of every fresh run.

    python -m measurementFiles.archive_run final
    python -m measurementFiles.archive_run alarms --scenario measurementFiles/scenario_alarms.json
"""
import argparse
import glob
import os
import shutil
import sqlite3

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("label")
    ap.add_argument("--scenario", help="scenario file used (copied too)")
    a = ap.parse_args()
    out = os.path.join(ROOT, "measurements", a.label)
    os.makedirs(out, exist_ok=True)

    logs = sorted(glob.glob(os.path.join(ROOT, "logs", "run_*.log")), key=os.path.getmtime)
    if logs:
        shutil.copy2(logs[-1], out)
        print("log      ", os.path.basename(logs[-1]))
    for f in sorted(glob.glob(os.path.join(ROOT, "logs", "latency_node*.csv"))):
        shutil.copy2(f, out)
        print("latency  ", os.path.basename(f))
    for f in sorted(glob.glob(os.path.join(ROOT, "simulator", "data", "*.db"))):
        dst = os.path.join(out, os.path.basename(f))
        src, tgt = sqlite3.connect(f), sqlite3.connect(dst)
        src.backup(tgt)               # consistent copy even with a WAL file
        n = tgt.execute("SELECT COUNT(*) FROM telemetry_buffer").fetchone()[0]
        src.close(); tgt.close()
        print(f"database  {os.path.basename(f)} ({n} rows)")
    if a.scenario:
        shutil.copy2(a.scenario, out)
    print("archived to", out)


if __name__ == "__main__":
    main()
