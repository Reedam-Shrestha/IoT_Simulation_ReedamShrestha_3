"""
runs until q / ctrl+c unless duration_s > 0 in scenario.json.

keys while running (on linux/mac type letter + enter):
    1 / 2 / 3 = select node     i = intrusion
    s = supply cut on/off       p = ph excursion
    o = outage all nodes        n = outage selected node
    q = quit
"""
import argparse
import json
import os
import queue
import random
import sys
import threading
import time

from simulator.generator import NodeGenerator, LOCAL_UTC_OFFSET_H
from simulator.buffer import Buffer
from simulator.mqtt_client import TBClient
from simulator.logger import log, open_log
from dotenv import load_dotenv

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
load_dotenv(os.path.join(ROOT, ".env"))


def in_burst(r):
    """Fast sampling while any measured value is still beyond its alarm CLEAR level.
    ph / turbidity / tds are None during a supply cut (flow gating), so they
    never trigger burst mode."""
    t, p, d = r["turbidity_ntu"], r["ph"], r["tds_ppm"]
    return ((t is not None and t >= 40)
            or (p is not None and (p < 6.7 or p > 8.3))
            or (d is not None and d >= 450))


def fmt(value, spec):
    """Format a reading for the log; '--' when it was withheld."""
    return "--" if value is None else format(value, spec)


class Node:
    """One virtual edge node = sensor model + SQLite buffer + MQTT client."""

    def __init__(self, cfg, token, settings, start, speed, keep_old_data, phase_shift=0.0):
        self.name = cfg["name"]
        self.start = start                       # wall-clock time when the run began
        self.speed = speed                       # time compression (10 = 10x faster physics)
        self.phase_shift = phase_shift           # moves the simulated clock of day (start_hour)
        self.base_interval = settings["baseline_interval_s"]
        self.burst_interval = settings["burst_interval_s"]
        self.sensor = NodeGenerator(cfg["name"], cfg["lat"], cfg["lon"], cfg.get("seed"))
        self.rssi_rng = random.Random(cfg.get("seed", 0) + 100)

        data_dir = os.path.join(HERE, "data")
        os.makedirs(data_dir, exist_ok=True)
        db_path = os.path.join(data_dir, self.name + ".db")
        latency_csv = os.path.join(ROOT, "logs", "latency_" + self.name + ".csv")
        if not keep_old_data:                    # a fresh database makes the demo repeatable
            for ending in ("", "-wal", "-shm"):
                if os.path.exists(db_path + ending):
                    os.remove(db_path + ending)
            if os.path.exists(latency_csv):
                os.remove(latency_csv)

        self.buffer = Buffer(db_path, settings["buffer_max_rows"])
        self.client = TBClient(token, self.buffer, self.name)
        self.next_reading = start                # when the next reading is due
        self.generated = 0
        self.lost = 0                            # unsynced rows dropped because the buffer was full
        self.burst = False

    def physics_time(self, wall_time):
        """The sensor model runs on a compressed clock so events happen quickly.
        phase_shift lets the simulated day start at a chosen hour."""
        return self.start + (wall_time - self.start) * self.speed + self.phase_shift

    def take_readings(self, now):
        """Make every reading that is due. Each one goes into SQLite first."""
        while self.next_reading <= now:
            ts = self.next_reading
            r = self.sensor.read(self.physics_time(ts))
            r["buf_depth"] = self.buffer.depth()
            if self.client.outage:
                r["rssi"] = -115
            else:
                r["rssi"] = round(-85 + self.rssi_rng.gauss(0, 3))

            dropped = self.buffer.add(int(ts * 1000), r)      # SQLite FIRST
            self.generated += 1
            if dropped > 0:
                self.lost += dropped
                log(f"[EVICT] {self.name} buffer full: dropped {dropped} oldest unsynced rows")

            self.burst = in_burst(r)
            if self.burst:
                self.next_reading += self.burst_interval
            else:
                self.next_reading += self.base_interval

            if self.client.outage:
                label = "[OUTAGE]"
            elif not self.client.connected.is_set():
                label = "[OFFLINE]"
            else:
                label = "[LIVE]"
            suffix = " BURST" if self.burst else ""
            if self.sensor.supply_cut:
                suffix += " SUPPLY-CUT (ph/NTU/TDS withheld)"
            log(f"{label} {self.name} ph={fmt(r['ph'], '.2f')} NTU={fmt(r['turbidity_ntu'], '.1f')} "
                f"TDS={fmt(r['tds_ppm'], '.0f')} T={r['water_temp_c']:.1f} F={r['flow_lpm']:.1f} "
                f"| buffer={self.buffer.depth()}{suffix}")


def apply_event(event, nodes, event_time, default_peak):
    """Carry out one scenario event on the chosen node(s)."""
    kind = event["event"]
    if event["node"] == "all":
        chosen = list(nodes.values())
    elif event["node"] in nodes:
        chosen = [nodes[event["node"]]]
    else:
        chosen = []

    for node in chosen:
        if kind == "intrusion":
            peak = event.get("peak_ntu", default_peak)
            surge = event.get("surge")                    # 0 = silent ingress, flow unchanged
            node.sensor.start_intrusion(node.physics_time(event_time), peak_ntu=peak,
                                        rise_s=event.get("rise_s", 180),
                                        tau_s=event.get("tau_s", 1800), surge=surge)
            note = " (silent: flow unchanged)" if surge == 0 else ""
            log(f"[EVENT] intrusion on {node.name}, peak {peak} NTU{note}")
        elif kind == "ph_event":
            delta = event.get("delta", 1.8)
            node.sensor.start_ph_event(node.physics_time(event_time), delta=delta,
                                       rise_s=event.get("rise_s", 120),
                                       tau_s=event.get("tau_s", 3000))
            log(f"[EVENT] pH excursion on {node.name}, {delta:+.1f} pH (alkaline dosing fault)")
        elif kind == "supply_cut_start":
            node.sensor.set_supply_cut(True)
            log(f"[EVENT] supply cut on {node.name} (flow 0, ph/NTU/TDS withheld)")
        elif kind == "supply_cut_end":
            node.sensor.set_supply_cut(False)
            log(f"[EVENT] supply restored on {node.name}")
        elif kind == "outage_start":
            node.client.start_outage()
        elif kind == "outage_end":
            node.client.end_outage()
        else:
            log(f"[EVENT] unknown event '{kind}' ignored")


def start_key_reader(keys):
    """Read key presses in a background thread and put them in a queue."""
    def read_keys():
        try:
            import msvcrt                          # Windows
        except ImportError:                        # Linux / macOS: type a letter + Enter
            for line in sys.stdin:
                for ch in line.strip().lower():
                    keys.put(ch)
            return
        while True:
            if msvcrt.kbhit():
                keys.put(msvcrt.getwch().lower())
            time.sleep(0.05)
    threading.Thread(target=read_keys, daemon=True).start()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--scenario", default=os.path.join(HERE, "scenario.json"))
    parser.add_argument("--speed", type=float, default=None)
    parser.add_argument("--keep", action="store_true", help="keep old SQLite files")
    parser.add_argument("--no-events", action="store_true",
                        help="ignore the scenario timeline; only keyboard events happen")
    args = parser.parse_args()

    with open(args.scenario) as f:
        settings = json.load(f)
    if args.no_events:
        settings["timeline"] = []
    speed = args.speed or settings["speed"]
    batch_rows = settings.get("batch_size", 50)      # upper limit; set_rate() may lower it
    duration = settings.get("duration_s", 0)         # 0 / missing = run until stopped

    os.makedirs(os.path.join(ROOT, "logs"), exist_ok=True)
    open_log(os.path.join(ROOT, "logs", time.strftime("run_%Y%m%d_%H%M%S.log")))

    start = time.time()

    # Optional: start the simulated day at a chosen local hour, so the diurnal
    # temperature rise is visible during a short demo.
    phase_shift = 0.0
    if settings.get("start_hour") is not None:
        local_hour = ((start / 3600.0) + LOCAL_UTC_OFFSET_H) % 24
        phase_shift = ((settings["start_hour"] - local_hour) % 24) * 3600.0

    nodes = {}
    for cfg in settings["nodes"]:
        token = os.getenv(cfg["name"].upper())      # "node1" -> NODE1
        if not token or "PASTE" in token:
            log(f"[SETUP] {cfg['name']} has no {cfg['name'].upper()} in .env - skipped")
            continue
        nodes[cfg["name"]] = Node(cfg, token, settings, start, speed, args.keep, phase_shift)
    if len(nodes) == 0:
        log("[SETUP] no nodes to run")
        return

    for node in nodes.values():
        node.client.set_rate(len(nodes))
        node.client.max_rows = min(node.client.max_rows, batch_rows)

    timeline = sorted(settings.get("timeline", []), key=lambda e: e["t"])
    next_event = 0
    keys = queue.Queue()
    start_key_reader(keys)
    selected = list(nodes)[0]
    mode = "free-run, keyboard events only" if not timeline else f"{len(timeline)} scripted events"
    stop_note = "until q / Ctrl+C" if not duration else f"for {duration}s"
    log(f"[START] nodes={list(nodes)} speed={speed}x {mode}, running {stop_note}")
    log("[KEYS] 1/2/3 select node | i intrusion | s supply cut | p pH excursion | "
        "o outage all | n outage node | q quit")

    try:
        while True:
            now = time.time()
            elapsed = now - start
            if duration and elapsed >= duration:
                log("[STOP] scenario duration reached")
                break

            # 1) scenario events that are due
            while next_event < len(timeline) and timeline[next_event]["t"] <= elapsed:
                event = timeline[next_event]
                apply_event(event, nodes, start + event["t"], settings["default_peak_ntu"])
                next_event += 1

            # 2) keyboard commands (for the live demo)
            quit_now = False
            while not keys.empty():
                key = keys.get()
                if key == "q":
                    quit_now = True
                elif key in "123" and "node" + key in nodes:
                    selected = "node" + key
                    log(f"[KEY] selected {selected}")
                elif key == "i":
                    apply_event({"event": "intrusion", "node": selected}, nodes, time.time(),
                                settings["default_peak_ntu"])
                elif key == "p":
                    apply_event({"event": "ph_event", "node": selected}, nodes, time.time(), 0)
                elif key == "s":
                    on = not nodes[selected].sensor.supply_cut
                    kind = "supply_cut_start" if on else "supply_cut_end"
                    apply_event({"event": kind, "node": selected}, nodes, time.time(), 0)
                elif key == "o":
                    any_down = any(n.client.outage for n in nodes.values())
                    kind = "outage_end" if any_down else "outage_start"
                    apply_event({"event": kind, "node": "all"}, nodes, time.time(), 0)
                elif key == "n":
                    kind = "outage_end" if nodes[selected].client.outage else "outage_start"
                    apply_event({"event": kind, "node": selected}, nodes, time.time(), 0)
            if quit_now:
                log("[STOP] quit key")
                break

            # 3) every node: read -> SQLite -> (re)connect -> send. None of these waits.
            for node in nodes.values():
                node.take_readings(now)
                node.client.try_connect()
                node.client.flush()
            time.sleep(0.2)

    except KeyboardInterrupt:
        log("[STOP] Ctrl+C")
    finally:
        for node in nodes.values():
            node.client.drain()
            delivered = node.client.synced_total
            ratio = 100.0 * delivered / node.generated if node.generated else 0.0
            log(f"[SUMMARY] {node.name} generated={node.generated} synced={delivered} "
                f"unsynced={node.buffer.depth()} evicted={node.lost} delivery={ratio:.2f}%")
            node.client.close()


if __name__ == "__main__":
    main()