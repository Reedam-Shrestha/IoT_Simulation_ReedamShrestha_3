"""measure_size.py - source line counts and the size of a full 12,000-row buffer.

    python -m measurementFiles.measure_size

Line counts cover the five modules in simulator/ (main, generator, buffer, mqtt_client, logger).
The buffer is filled with 12,000 generator rows at the 5 s baseline interval, then checkpointed,
so the number is the real on-disk size of a full buffer (the run databases are far smaller).
"""
import argparse
import os
import tempfile

from simulator.buffer import Buffer
from simulator.generator import NodeGenerator

HERE = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "simulator")
MODULES = ["main.py", "generator.py", "buffer.py", "mqtt_client.py", "logger.py"]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rows", type=int, default=12000)
    a = ap.parse_args()
    tot = nb = 0
    print(f"{'file':16} {'lines':>6} {'non-blank':>10}")
    for m in MODULES:
        p = os.path.join(HERE, m)
        if not os.path.exists(p):
            print(f"{m:16} missing")
            continue
        lines = open(p, encoding="utf-8").read().splitlines()
        n = sum(1 for l in lines if l.strip())
        tot += len(lines); nb += n
        print(f"{m:16} {len(lines):6d} {n:10d}")
    print(f"{'total':16} {tot:6d} {nb:10d}")

    with tempfile.TemporaryDirectory() as d:
        path = os.path.join(d, "size.db")
        b = Buffer(path, max_rows=a.rows)
        g = NodeGenerator("size", 27.9124, 85.1582, seed=1)
        start = 1_794_614_400
        for i in range(a.rows):
            t = start + i * 5
            b.add(int(t * 1000), g.read(t))
        b.db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        b.db.commit()
        size = os.path.getsize(path)
        print(f"\nbuffer with {b.total()} rows: {size / 1024:.0f} KiB = {size / 1024 / 1024:.2f} MiB "
              f"({size / b.total():.0f} bytes/row)")
        b.db.close()


if __name__ == "__main__":
    main()
