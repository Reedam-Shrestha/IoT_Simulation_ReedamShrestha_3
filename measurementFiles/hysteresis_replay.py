"""hysteresis_replay.py - model replay: how often does a single threshold flap during a washout,
versus the create/clear pair? Uses generator.py only (no network, no ThingsBoard).

    python -m measurementFiles.hysteresis_replay                       # 120 NTU event, 50 vs 50/40
    python -m measurementFiles.hysteresis_replay --peak 400 --create 200 --clear 150
    python -m measurementFiles.hysteresis_replay --step 1               # 1 s of physics time per sample

Default step is 10 physics seconds = one burst-mode sample (1 s wall x speed 10).
"""
import argparse
import statistics as st

from simulator.generator import NodeGenerator

START = 1_794_614_400


def run(seed, peak, create, clear, step, hours):
    g = NodeGenerator("n", 27.9, 85.1, seed=seed)
    g.start_intrusion(START + 300, peak_ntu=peak, surge=0)
    above = prev = None
    changes = single_alarms = pair_alarms = 0
    active = False
    for k in range(int(hours * 3600 / step)):
        v = g.read(START + k * step)["turbidity_ntu"]
        above = v > create
        if prev is not None and above != prev:
            changes += 1
            single_alarms += above
        prev = above
        if not active and v > create:
            active, pair_alarms = True, pair_alarms + 1
        elif active and v < clear:
            active = False
    return changes, single_alarms, pair_alarms


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--peak", type=float, default=120)
    ap.add_argument("--create", type=float, default=50)
    ap.add_argument("--clear", type=float, default=40)
    ap.add_argument("--step", type=float, default=10)
    ap.add_argument("--hours", type=float, default=6)
    ap.add_argument("--seeds", type=int, nargs="+", default=list(range(1, 21)))
    a = ap.parse_args()
    print(f"peak {a.peak} NTU, single threshold {a.create}, pair {a.create}/{a.clear}, "
          f"step {a.step} s, {a.hours} h\n")
    res = []
    for s in a.seeds:
        ch, sa, pa = run(s, a.peak, a.create, a.clear, a.step, a.hours)
        res.append((ch, sa, pa))
        print(f"seed {s:2d}: single threshold {ch:2d} state changes ({sa} alarms created); "
              f"{a.create:g}/{a.clear:g} pair {pa} alarm(s)")
    print(f"\nmean over {len(res)} seeds: single threshold {st.mean(r[0] for r in res):.1f} "
          f"state changes ({st.mean(r[1] for r in res):.1f} alarms); pair {st.mean(r[2] for r in res):.1f} alarm(s)")
    print("quote the seed you used for the figure (node2 uses seed 2, node1 seed 1) and the mean.")


if __name__ == "__main__":
    main()
