"""test_batch.py - which batch sizes work with thingsboard rate limits?"""
import os, time
from dotenv import load_dotenv
from buffer import Buffer
from mqtt_client import TBClient, KEYS_PER_ROW

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
load_dotenv(os.path.join(ROOT, ".env"))
tok = os.getenv("NODE1")
EXPORT = os.path.join(ROOT, "tb_export")       # scratch dbs
os.makedirs(EXPORT, exist_ok=True)
c = TBClient(tok, Buffer(os.path.join(EXPORT, "t.db")))

def connect():
    # use client's own backoff, dont reset next_try
    while not c.connected.is_set():
        c.try_connect()
        time.sleep(0.5)

base = int(time.time() * 1000) - 3_600_000     # 1 hour in past
for n in [5, 7, 10, 11, 12, 15, 20]:
    connect()
    rows = [{"id": i, "ts_ms": base + i * 1000, "ph": 7.1, "turbidity_ntu": 5.0,
             "tds_ppm": 200, "water_temp_c": 18.0, "flow_lpm": 12.0,
             "lat": 27.9, "lon": 85.1, "rssi": -72, "buf_depth": 0} for i in range(n)]
    base += 100_000
    ok = c._publish_wait([c._to_msg(r) for r in rows])
    print(f"batch of {n:3d} rows = {n*KEYS_PER_ROW:3d} data points -> "
          f"{'OK' if ok else 'FAILED (connection dropped)'}")
    time.sleep(3)