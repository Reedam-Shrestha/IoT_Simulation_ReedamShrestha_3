import argparse
import csv
import os
import ssl
import time

import paho.mqtt.client as mqtt
from dotenv import load_dotenv

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
load_dotenv(os.path.join(ROOT, ".env"))
HOST, PORT = os.getenv("BROKER"), 8883
TOPIC = os.getenv("TOPIC") or "v1/devices/me/telemetry"
KEYS = 9
TIMEOUT = 10


def make_client(token):
    try:
        c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION1)
    except AttributeError:
        c = mqtt.Client()
    c.username_pw_set(token, "")
    c.tls_set(cert_reqs=ssl.CERT_REQUIRED)
    return c


def trial(token, n_rows):
    """returns (accepted, seconds or None, note)"""
    state = {"rc": None, "acks": {}, "down": False}
    c = make_client(token)
    c.on_connect = lambda cl, ud, fl, rc: state.update(rc=rc)
    c.on_publish = lambda cl, ud, mid: state["acks"].__setitem__(mid, time.perf_counter())
    c.on_disconnect = lambda cl, ud, rc: state.update(down=True)
    try:
        c.connect(HOST, PORT, keepalive=60)
    except OSError as e:
        return False, None, f"connect failed: {e}"
    c.loop_start()
    t = time.time()
    while state["rc"] is None and time.time() - t < 10:
        time.sleep(0.05)
    if state["rc"] != 0:
        c.loop_stop()
        return False, None, f"connect rc={state['rc']}"
    now = int(time.time() * 1000)
    payload = [{"ts": now - (n_rows - i) * 1000,
                "values": {f"x{k}": round(i + k / 10, 2) for k in range(1, KEYS + 1)}}
               for i in range(n_rows)]
    import json
    t0 = time.perf_counter()
    info = c.publish(TOPIC, json.dumps(payload), qos=1)
    note = ""
    while time.perf_counter() - t0 < TIMEOUT:
        if info.mid in state["acks"]:
            break
        if state["down"]:
            note = "disconnected by broker"
            break
        time.sleep(0.01)
    ok = info.mid in state["acks"]
    secs = state["acks"][info.mid] - t0 if ok else None
    if not ok and not note:
        note = "no PUBACK in 10 s"
    c.loop_stop()
    try:
        c.disconnect()
    except Exception:
        pass
    return ok, secs, note


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--node", default="node1")
    ap.add_argument("--sizes", type=int, nargs="+", default=[5, 7, 10, 11, 12, 15, 20])
    ap.add_argument("--trials", type=int, default=3)
    ap.add_argument("--gap", type=float, default=5.0, help="s between trials (refills the rate budget)")
    a = ap.parse_args()
    token = os.getenv(a.node.upper())
    if not token or not HOST:
        raise SystemExit(f"{a.node.upper()} / BROKER missing in .env")
    os.makedirs(os.path.join(ROOT, "measurements"), exist_ok=True)
    raw, summary = [], []
    for n in a.sizes:
        times, ok_count = [], 0
        for k in range(1, a.trials + 1):
            ok, secs, note = trial(token, n)
            raw.append([n, n * KEYS, k, ok, "" if secs is None else round(secs, 3), note])
            print(f"rows={n:3d} points={n * KEYS:4d} trial {k}: "
                  f"{'ok  %.3f s' % secs if ok else 'FAILED ' + note}")
            ok_count += ok
            if ok:
                times.append(secs)
            time.sleep(a.gap)
        mean = sum(times) / len(times) if times else None
        summary.append([n, n * KEYS, ok_count, "" if mean is None else round(mean, 3),
                        "" if mean is None else round(n / mean, 2)])
    with open(os.path.join(ROOT, "measurements", "batch_sweep_raw.csv"), "w", newline="") as f:
        w = csv.writer(f); w.writerow(["rows", "points", "trial", "accepted", "seconds", "note"]); w.writerows(raw)
    with open(os.path.join(ROOT, "measurements", "batch_sweep.csv"), "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["Rows", "Data points", f"Accepted (of {a.trials})", "Mean time (s)", "Rows/s"])
        w.writerows(summary)
    print("\nTable V")
    for r in summary:
        print("  ", r)
    good = [r for r in summary if r[2] == a.trials]
    if good:
        big = max(good, key=lambda r: r[0]); best = max(good, key=lambda r: r[4])
        print(f"\nlargest batch accepted in all trials: {big[0]} rows ({big[1]} points)")
        print(f"best rows/s: {best[4]} at {best[0]} rows")


if __name__ == "__main__":
    main()
