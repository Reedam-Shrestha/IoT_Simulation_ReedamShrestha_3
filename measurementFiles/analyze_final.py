"""analyze_final.py - latency, delivery, backlog, drain and recovery numbers for one archived run.

    python -m measurementFiles.analyze_final measurements/final

Folder must hold run_*.log and latency_node*.csv (archive_run.py puts them there).
Writes results.json, per_node.csv and (if matplotlib is installed) fig12_buffer_depth.png and
fig16_latency_hist.png into <folder>/results/.

"Live" row = buf_depth == 0 AND latency < 10 s. The first row of an outage also has
buf_depth 0 but is replayed (latency ~ outage length), so it must be excluded.
"""
import csv
import glob
import json
import os
import re
import sqlite3
import statistics as st
import sys

LIVE_MAX_MS = 10_000


def pct(a, p):
    a = sorted(a)
    k = (len(a) - 1) * p
    f = int(k)
    c = min(f + 1, len(a) - 1)
    return a[f] + (a[c] - a[f]) * (k - f)


def secs(h, m, s):
    return int(h) * 3600 + int(m) * 60 + int(s)


def parse_log(path):
    L = {"start": None, "out_start": None, "out_end": None, "backlog": {}, "flushed": {},
         "summary": {}, "evict_lines": 0, "events": []}
    rx_line = re.compile(r"^\[(\d\d):(\d\d):(\d\d)\] (.*)$")
    for raw in open(path, encoding="utf-8", errors="ignore"):
        m = rx_line.match(raw.strip())
        if not m:
            continue
        t, msg = secs(*m.groups()[:3]), m.group(4)
        if msg.startswith("[START]") and L["start"] is None:
            L["start"] = t
        elif msg.startswith("[EVENT]"):
            L["events"].append((t, msg))
        elif "link down" in msg and L["out_start"] is None:
            L["out_start"] = t
        elif "outage ended" in msg and L["out_end"] is None:
            L["out_end"] = t
        elif msg.startswith("[EVICT]"):
            L["evict_lines"] += 1
        elif msg.startswith("[SUMMARY]"):
            s = re.search(r"(node\d) generated=(\d+) synced=(\d+) unsynced=(\d+) "
                          r"evicted=(\d+) delivery=([\d.]+)%", msg)
            if s:
                L["summary"][s.group(1)] = dict(generated=int(s.group(2)), synced=int(s.group(3)),
                                                unsynced=int(s.group(4)), evicted=int(s.group(5)),
                                                delivery=float(s.group(6)))
        elif L["out_end"] is not None:
            f = re.search(r"\[FLUSHING\] (node\d) 0/(\d+) ", msg)
            if f and f.group(1) not in L["backlog"]:
                L["backlog"][f.group(1)] = (int(f.group(2)), t)
            f = re.search(r"\[FLUSHED\] (node\d) (\d+) rows in ([\d.]+)s", msg)
            if f and f.group(1) not in L["flushed"]:
                L["flushed"][f.group(1)] = (int(f.group(2)), float(f.group(3)), t)
    return L


def read_csv(path):
    return [{k: (int(v) if v != "" else None) for k, v in r.items()}
            for r in csv.DictReader(open(path, newline=""))]


def main():
    if len(sys.argv) < 2:
        raise SystemExit(__doc__)
    d = sys.argv[1]
    logs = sorted(glob.glob(os.path.join(d, "run_*.log")))
    if not logs:
        raise SystemExit("no run_*.log in " + d)
    L = parse_log(logs[-1])
    data = {}
    for f in sorted(glob.glob(os.path.join(d, "latency_node*.csv"))):
        data[re.search(r"(node\d)", f).group(1)] = read_csv(f)

    res = {"run_log": os.path.basename(logs[-1]), "nodes": {}}
    live_all, live_ex = [], []
    t0 = min(r["ts_ms"] for rows in data.values() for r in rows)
    out_first_ts = None
    print(f"run log: {res['run_log']}")
    if L["out_start"] is not None and L["out_end"] is not None:
        print(f"outage: {L['out_end'] - L['out_start']} s (log clock)")
    print("\nper node")
    for n, rows in data.items():
        ts = [r["ts_ms"] for r in rows]
        live = [r["latency_ms"] for r in rows if r["buf_depth"] == 0 and r["latency_ms"] < LIVE_MAX_MS]
        excl = [r for r in rows if r["buf_depth"] == 0 and r["latency_ms"] >= LIVE_MAX_MS]
        if excl and (out_first_ts is None or excl[0]["ts_ms"] < out_first_ts):
            out_first_ts = excl[0]["ts_ms"]
        live_all += live
        live_ex += live[1:]
        info = {"rows_csv": len(rows), "unique_ts": len(set(ts)),
                "ts_monotonic_in_ack_order": all(a < b for a, b in zip(ts, ts[1:])),
                "live_rows": len(live), "startup_ms": live[0] if live else None,
                "excluded_replayed_buf0_ms": [r["latency_ms"] for r in excl],
                "peak_buf_depth_at_acquisition": max(r["buf_depth"] or 0 for r in rows)}
        if n in L["backlog"] and n in L["flushed"] and L["out_end"] is not None:
            B, _ = L["backlog"][n]
            rows_sent, drain_s, t_done = L["flushed"][n]
            r_d, r_a = rows_sent / drain_s, (rows_sent - B) / drain_s
            info.update(backlog_at_reconnect=B, rows_sent_during_drain=rows_sent,
                        drain_s=drain_s, recovery_s=t_done - L["out_end"],
                        drain_rate=round(r_d, 2), arrival_rate=round(r_a, 2),
                        eq9_pred_s=round(B / (r_d - r_a), 1) if r_d > r_a else None)
        if n in L["summary"]:
            info["summary"] = L["summary"][n]
        res["nodes"][n] = info
        print(f"  {n}: {info}")

    if live_all:
        res["latency_live"] = dict(n=len(live_all), mean=round(st.mean(live_all)),
                                   median=st.median(live_all), p95=round(pct(live_all, .95)),
                                   p99=round(pct(live_all, .99)), max=max(live_all),
                                   n_excl_startup=len(live_ex), max_excl_startup=max(live_ex))
        print("\nlive latency (ms):", res["latency_live"])
    gen = sum(s["generated"] for s in L["summary"].values())
    syn = sum(s["synced"] for s in L["summary"].values())
    ev = sum(s["evicted"] for s in L["summary"].values())
    if gen:
        res["delivery"] = dict(generated=gen, synced=syn, evicted=ev, ratio_pct=round(100 * syn / gen, 2))
        print("delivery:", res["delivery"])
    if L["evict_lines"]:
        print("[EVICT] lines in log:", L["evict_lines"])
    res["events_logged"] = [m for _, m in L["events"]]

    # sqlite sanity (if databases were archived)
    for f in sorted(glob.glob(os.path.join(d, "node*.db"))):
        n = os.path.basename(f)[:-3]
        c = sqlite3.connect(f)
        total, unsynced, lo, hi = c.execute(
            "SELECT COUNT(*), SUM(synced=0), MIN(ts_ms), MAX(ts_ms) FROM telemetry_buffer").fetchone()
        print(f"db {n}: rows={total} unsynced={unsynced} ts_ms {lo}..{hi}")
        res["nodes"].setdefault(n, {})["db"] = dict(rows=total, unsynced=unsynced, min_ts=lo, max_ts=hi)
        c.close()

    out = os.path.join(d, "results")
    os.makedirs(out, exist_ok=True)
    json.dump(res, open(os.path.join(out, "results.json"), "w"), indent=2)
    with open(os.path.join(out, "per_node.csv"), "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["node", "rows", "peak_backlog", "recovery_s", "drain_rows_s", "arrival_rows_s", "eq9_s"])
        for n, i in res["nodes"].items():
            if "rows_csv" in i:
                w.writerow([n, i["rows_csv"], i.get("backlog_at_reconnect"), i.get("recovery_s"),
                            i.get("drain_rate"), i.get("arrival_rate"), i.get("eq9_pred_s")])
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
        fig, ax = plt.subplots(figsize=(3.4, 2.4), dpi=300)
        for n, rows in data.items():
            ax.plot([(r["ts_ms"] - t0) / 1000 for r in rows], [r["buf_depth"] for r in rows],
                    label=n, linewidth=1)
        if out_first_ts is not None and L["out_start"] is not None and L["out_end"] is not None:
            s = (out_first_ts - t0) / 1000
            ax.axvspan(s, s + (L["out_end"] - L["out_start"]), color="0.85", label="outage")
        ax.set_xlabel("Scenario time (s)"); ax.set_ylabel("Unsynced rows")
        ax.legend(fontsize=6); fig.tight_layout()
        fig.savefig(os.path.join(out, "fig12_buffer_depth.png"))
        fig, ax = plt.subplots(figsize=(3.4, 2.4), dpi=300)
        ax.hist(live_all, bins=60, color="0.35")
        ax.axvline(st.median(live_all), color="k", ls="--", lw=1, label=f"median {st.median(live_all):.0f} ms")
        ax.axvline(pct(live_all, .95), color="r", ls=":", lw=1, label=f"P95 {pct(live_all, .95):.0f} ms")
        ax.set_xlabel("Live latency (ms)"); ax.set_ylabel("Messages"); ax.legend(fontsize=6)
        fig.tight_layout(); fig.savefig(os.path.join(out, "fig16_latency_hist.png"))
        print("figures written")
    except ImportError:
        print("matplotlib not installed: pip install matplotlib to get the figures")
    print("results in", out)


if __name__ == "__main__":
    main()
