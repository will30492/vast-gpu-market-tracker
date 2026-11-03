"""Account data from the Vast API (only when an API key is configured).

Endpoints (from vast-cli and docs.vast.ai):
  GET /users/current/                       balance / credit
  GET /machines/?owner=me                   my machines: listed_gpu_cost, gpu_occupancy, reliability
  GET /users/me/machine-earnings/?owner=me&sday=&eday=   earnings (days since epoch)
  GET /metrics/gpu/history/?gpu_name=...    official supply/demand history (host keys only)
Everything is best-effort: a failure here never breaks the market tracker."""
import json
import logging
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone

from . import config, db, settings

log = logging.getLogger("vast.host")
STATUS = {"ok": None, "error": None, "ts": None, "user": None, "endpoints": {}}


def _get(path, params=None):
    key = config.api_key()
    if not key:
        raise RuntimeError("no API key")
    url = f"{config.CONSOLE_BASE}{path}"
    if params:
        url += "?" + urllib.parse.urlencode({k: v for k, v in params.items() if v is not None})
    req = urllib.request.Request(url, headers={"Authorization": f"Bearer {key}", "Accept": "application/json",
                                               "User-Agent": "vast-tracker/2.0"})
    for attempt in range(3):
        try:
            with urllib.request.urlopen(req, timeout=60) as r:
                STATUS["endpoints"][path] = "ok"
                return json.load(r)
        except urllib.error.HTTPError as e:
            STATUS["endpoints"][path] = f"HTTP {e.code}"
            if e.code == 429 and attempt < 2:
                time.sleep(3 * (attempt + 1))
                continue
            raise


def now_iso():
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def collect():
    if not config.api_key():
        STATUS.update(ok=None, error="no API key configured")
        return
    ts = now_iso()
    errors = []
    with db.connect() as con:
        try:
            u = _get("/users/current/")
            u.pop("api_key", None)
            STATUS["user"] = {k: u.get(k) for k in ("id", "username", "email", "balance", "credit")}
            con.execute("INSERT OR REPLACE INTO account_obs VALUES (?,?,?,?)",
                        (ts, u.get("balance"), u.get("credit"), json.dumps(u)[:20000]))
        except Exception as e:
            errors.append(f"user: {e}")
        try:
            ms = _get("/machines/", {"owner": "me"}).get("machines", [])
            ids = []
            for m in ms:
                mid = m.get("machine_id") or m.get("id")
                ids.append(int(mid))
                con.execute("INSERT OR REPLACE INTO host_obs VALUES (?,?,?,?,?,?,?)",
                            (ts, mid, m.get("listed_gpu_cost"), json.dumps(m.get("gpu_occupancy")),
                             m.get("reliability2") or m.get("reliability"), m.get("num_reports"),
                             json.dumps(m)[:20000]))
            if ids and not settings.my_ids():
                settings.update({"my_machine_ids": ",".join(map(str, ids))})
                log.info("auto-configured my machines from API key: %s", ids)
        except Exception as e:
            errors.append(f"machines: {e}")
        try:
            today = time.time() / 86400
            res = _get("/users/me/machine-earnings/", {"owner": "me", "sday": today - 60, "eday": today})
            for row in (res.get("per_day") or []) if isinstance(res, dict) else []:
                day = row.get("day")
                if isinstance(day, (int, float)):
                    day = datetime.fromtimestamp(day * 86400, timezone.utc).date().isoformat()
                vals = [float(row.get(k) or 0) for k in ("gpu_earn", "sto_earn", "bwu_earn", "bwd_earn")]
                con.execute("INSERT OR REPLACE INTO earnings_daily VALUES (?,?,?,?,?,?,?,?)",
                            (day, row.get("machine_id") or 0, *vals, sum(vals), json.dumps(row)))
            con.execute("INSERT OR REPLACE INTO settings(key, value) VALUES ('_earnings_raw', ?)",
                        (json.dumps(res)[:200000],))
        except Exception as e:
            errors.append(f"earnings: {e}")
    STATUS.update(ok=not errors, error="; ".join(errors) or None, ts=ts)
    if errors:
        log.warning("host api: %s", STATUS["error"])


def backfill_history(days=90):
    """Pull Vast's official hourly history for the focus GPU (host API key required)."""
    if not config.api_key():
        return 0
    gpu = settings.get("focus_gpu")
    end = int(time.time())
    try:
        res = _get("/metrics/gpu/history/", {"gpu_name": gpu, "verified": "all",
                                             "start": end - days * 86400, "end": end, "step": 3600})
    except Exception as e:
        STATUS["endpoints"]["history"] = str(e)[:200]
        return 0
    with db.connect() as con:
        con.execute("INSERT OR REPLACE INTO settings(key, value) VALUES ('_history_raw_sample', ?)",
                    (json.dumps(res)[:5000],))
        n = 0
        series = (res.get("gpus") or {}).get(gpu) if isinstance(res, dict) else None
        points = series if isinstance(series, list) else (series or {}).get("data", []) if series else []
        for p in points:
            t = p.get("timestamp") or p.get("ts") or p.get("time")
            if t is None:
                continue
            con.execute("INSERT OR REPLACE INTO official_history VALUES (?,?,?)", (int(t), gpu, json.dumps(p)))
            n += 1
    return n
