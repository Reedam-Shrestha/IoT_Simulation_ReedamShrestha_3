"""buffer.py - sqlite store and forward buffer.
every reading is saved here first, marked synced only after broker confirms (puback)."""
import sqlite3
import time

SCHEMA = """
PRAGMA journal_mode = WAL;
PRAGMA synchronous = NORMAL;
CREATE TABLE IF NOT EXISTS telemetry_buffer (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    ts_ms         INTEGER NOT NULL,   -- unix epoch ms
    ph            REAL,               -- NULL when supply is cut
    turbidity_ntu REAL,               -- NULL when supply is cut
    tds_ppm       REAL,               -- NULL when supply is cut
    water_temp_c  REAL NOT NULL,
    flow_lpm      REAL NOT NULL,
    lat           REAL,
    lon           REAL,
    rssi          REAL,               -- dBm
    buf_depth     INTEGER,            -- rows waiting when this row was taken
    synced        INTEGER NOT NULL DEFAULT 0   -- 0 waiting, 1 confirmed
);
CREATE INDEX IF NOT EXISTS idx_unsynced ON telemetry_buffer(synced, ts_ms);
"""

COLS = ["id", "ts_ms", "ph", "turbidity_ntu", "tds_ppm",
        "water_temp_c", "flow_lpm", "lat", "lon", "rssi", "buf_depth"]


class Buffer:
    def __init__(self, path="buffer.db", max_rows=12000):
        self.max_rows = max_rows
        self.db = sqlite3.connect(path, check_same_thread=False)
        self.db.executescript(SCHEMA)
        self._migrate()
        self.db.commit()

    def _migrate(self):
        # add missing columns to old db files
        have = {r[1] for r in self.db.execute("PRAGMA table_info(telemetry_buffer)")}
        for col, typ in (("rssi", "REAL"), ("buf_depth", "INTEGER")):
            if col not in have:
                self.db.execute(f"ALTER TABLE telemetry_buffer ADD COLUMN {col} {typ}")
        notnull = {r[1]: r[3] for r in self.db.execute("PRAGMA table_info(telemetry_buffer)")}
        if notnull.get("ph") == 1:
            raise RuntimeError("Old database file: ph/turbidity/tds must now allow NULL "
                               "(supply-cut gating). Delete sim/data/*.db or start without --keep.")

    def add(self, ts_ms, v):
        """save one reading, returns number of unsynced rows lost by eviction"""
        waiting = self.depth()
        self.db.execute(
            "INSERT INTO telemetry_buffer "
            "(ts_ms, ph, turbidity_ntu, tds_ppm, water_temp_c, flow_lpm, lat, lon, "
            "rssi, buf_depth) VALUES (?,?,?,?,?,?,?,?,?,?)",
            (ts_ms, v["ph"], v["turbidity_ntu"], v["tds_ppm"],
             v["water_temp_c"], v["flow_lpm"], v["latitude"], v["longitude"],
             v.get("rssi"), waiting))
        self.db.commit()
        return self._evict_if_full()

    def _evict_if_full(self):
        # when full: delete synced rows first, then oldest unsynced
        total = self.total()
        if total <= self.max_rows:
            return 0
        excess = total - self.max_rows
        cur = self.db.execute(
            "DELETE FROM telemetry_buffer WHERE id IN "
            "(SELECT id FROM telemetry_buffer WHERE synced=1 "
            " ORDER BY ts_ms LIMIT ?)", (excess,))
        left = excess - cur.rowcount
        dropped = 0
        if left > 0:
            cur = self.db.execute(
                "DELETE FROM telemetry_buffer WHERE id IN "
                "(SELECT id FROM telemetry_buffer WHERE synced=0 "
                " ORDER BY ts_ms LIMIT ?)", (left,))
            dropped = cur.rowcount
        self.db.commit()
        return dropped

    def next_batch(self, n=50):
        """oldest unsynced rows first"""
        cur = self.db.execute(
            "SELECT id, ts_ms, ph, turbidity_ntu, tds_ppm, water_temp_c, "
            "flow_lpm, lat, lon, rssi, buf_depth "
            "FROM telemetry_buffer WHERE synced=0 ORDER BY ts_ms LIMIT ?", (n,))
        return [dict(zip(COLS, r)) for r in cur.fetchall()]

    def mark_synced(self, ids):
        self.db.executemany(
            "UPDATE telemetry_buffer SET synced=1 WHERE id=?", [(i,) for i in ids])
        self.db.commit()

    def depth(self):
        """rows still waiting to be sent"""
        return self.db.execute(
            "SELECT COUNT(*) FROM telemetry_buffer WHERE synced=0").fetchone()[0]

    def total(self):
        return self.db.execute(
            "SELECT COUNT(*) FROM telemetry_buffer").fetchone()[0]


# self test: python buffer.py
if __name__ == "__main__":
    import os
    export = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                          "tb_export")
    os.makedirs(export, exist_ok=True)
    test_db = os.path.join(export, "test.db")
    for ext in ("", "-wal", "-shm"):
        if os.path.exists(test_db + ext):
            os.remove(test_db + ext)
    b = Buffer(test_db, max_rows=5)
    fake = {"ph": 7.1, "turbidity_ntu": 5.0, "tds_ppm": 200,
            "water_temp_c": 18.0, "flow_lpm": 12.0,
            "latitude": 27.9, "longitude": 85.1, "rssi": -70}
    now = int(time.time() * 1000)
    for k in range(8):                       # 8 rows, cap is 5
        b.add(now + k * 1000, fake)
    print("total rows (cap 5):", b.total())
    batch = b.next_batch(3)
    print("oldest ts in batch:", batch[0]["ts_ms"] - now, "ms (should be 3000)")
    b.mark_synced([r["id"] for r in batch])
    print("depth after syncing 3:", b.depth())
    print("buf_depth stored with each row:", [r["buf_depth"] for r in b.next_batch(10)])