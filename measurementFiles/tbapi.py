"""tbapi.py - tiny ThingsBoard REST helper (standard library only).

Reads from .env in the project root:
    TB_EMAIL, TB_PASSWORD   tenant login (falls back to EMAIL / PASSWORD)
    TB_URL                  optional, e.g. https://eu.thingsboard.cloud
                            (default: BROKER with the leading 'mqtt.' removed)
"""
import json
import os
import urllib.error
import urllib.parse
import urllib.request

from dotenv import load_dotenv

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
load_dotenv(os.path.join(ROOT, ".env"))


def base_url():
    url = os.getenv("TB_URL")
    if url:
        return url.rstrip("/")
    broker = os.getenv("BROKER", "")
    host = broker[5:] if broker.startswith("mqtt.") else broker
    if not host:
        raise SystemExit("Set TB_URL (or BROKER) in .env")
    return "https://" + host


class TB:
    def __init__(self):
        self.base = base_url()
        email = os.getenv("TB_EMAIL") or os.getenv("EMAIL")
        password = os.getenv("TB_PASSWORD") or os.getenv("PASSWORD")
        if not email or not password:
            raise SystemExit("Set TB_EMAIL and TB_PASSWORD in .env (tenant login)")
        self.token = self._call("POST", "/api/auth/login",
                                {"username": email, "password": password})["token"]

    def _call(self, method, path, body=None, params=None):
        url = self.base + path
        if params:
            url += "?" + urllib.parse.urlencode(params)
        data = None if body is None else json.dumps(body).encode()
        req = urllib.request.Request(url, data=data, method=method)
        req.add_header("Content-Type", "application/json")
        if getattr(self, "token", None):
            req.add_header("X-Authorization", "Bearer " + self.token)
        try:
            with urllib.request.urlopen(req, timeout=60) as r:
                return json.loads(r.read().decode() or "{}")
        except urllib.error.HTTPError as e:
            raise SystemExit(f"ThingsBoard {method} {path} -> HTTP {e.code}: "
                             f"{e.read().decode()[:300]}")

    def get(self, path, **params):
        return self._call("GET", path, params=params)

    def device_id(self, name):
        return self.get("/api/tenant/devices", deviceName=name)["id"]["id"]

    def alarms(self, device_id):
        """all alarms of a device, newest first"""
        out, page = [], 0
        while True:
            r = self.get(f"/api/alarm/DEVICE/{device_id}", pageSize=100, page=page,
                         sortProperty="createdTime", sortOrder="DESC")
            out += r.get("data", [])
            if not r.get("hasNext"):
                return out
            page += 1
  
    def timeseries(self, device_id, key, start_ms, end_ms):
        out = []
        cur_start = start_ms
        while cur_start <= end_ms:
            r = self.get(f"/api/plugins/telemetry/DEVICE/{device_id}/values/timeseries",
                         keys=key, startTs=cur_start, endTs=end_ms, limit=45000,
                         agg="NONE", orderBy="ASC")
            pts = r.get(key, [])
            if not pts:
                break
            out.extend(pts)
            if len(pts) < 45000:
                break
            cur_start = int(pts[-1]["ts"]) + 1
        return out

