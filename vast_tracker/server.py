"""Dashboard HTTP server (stdlib only): JSON API + single-page UI."""
import json
import logging
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import csv
import io
import os

from . import alerts, analysis, config, db, forecast, hostapi, market, settings

log = logging.getLogger("vast.server")
STATIC = Path(__file__).parent / "static"
STATE = {"next_run": None, "next_calibration": None}

WINDOWS = {"24h": timedelta(hours=24), "7d": timedelta(days=7), "30d": timedelta(days=30)}


def since(window):
    if window in WINDOWS:
        return (datetime.now(timezone.utc) - WINDOWS[window]).replace(microsecond=0).isoformat()
    return "0000"


def rows(con, sql, args=()):
    return [dict(r) for r in con.execute(sql, args)]


def downsample(points, n=80):
    if len(points) <= n:
        return points
    step = len(points) / n
    return [points[int(i * step)] for i in range(n)] + [points[-1]]


def api_summary():
    with db.connect() as con:
        last_collect = con.execute(
            "SELECT * FROM runs WHERE kind='collect' ORDER BY run_id DESC LIMIT 1").fetchone()
        last_ok = con.execute(
            "SELECT ts FROM runs WHERE kind='collect' AND ok=1 ORDER BY run_id DESC LIMIT 1").fetchone()
        cal = con.execute("SELECT id, ts, price_cap, target, candidates, api_calls FROM calibrations"
                          " ORDER BY id DESC LIMIT 1").fetchone()
        counts = con.execute(
            "SELECT (SELECT COUNT(*) FROM tracked) tracked, (SELECT COUNT(*) FROM machines) machines,"
            " (SELECT COUNT(*) FROM snapshots) snapshots,"
            " (SELECT COUNT(*) FROM runs WHERE kind='collect' AND ok=1) runs_ok,"
            " (SELECT COUNT(*) FROM runs WHERE ok=0) runs_failed").fetchone()
        cap_hist = rows(con, "SELECT ts, price_cap, candidates FROM calibrations ORDER BY id")
        fleet = rows(con, """
            SELECT s.ts, AVG(CASE WHEN s.listed=1 THEN s.utilization END) util,
                   AVG(s.price_hr) price, SUM(s.available) available, SUM(s.listed) listed,
                   COUNT(*) n
            FROM snapshots s GROUP BY s.run_id ORDER BY s.run_id""")
        errors = rows(con, "SELECT ts, kind, error FROM runs WHERE ok=0 ORDER BY run_id DESC LIMIT 5")
    return {
        "last_run": dict(last_collect) if last_collect else None,
        "last_ok_ts": last_ok[0] if last_ok else None,
        "calibration": dict(cal) if cal else None,
        "counts": dict(counts),
        "cap_history": cap_hist,
        "fleet": downsample(fleet, 400),
        "recent_errors": errors,
        "next_run": STATE["next_run"],
        "next_calibration": STATE["next_calibration"],
        "interval_s": config.INTERVAL_S,
        "target": config.TARGET_MACHINES,
        "filters": config.BASE_FILTER,
        "api_key": bool(config.api_key()),
    }


def api_machines(window, scope):
    lo = since(window)
    where = "WHERE m.machine_id IN (SELECT machine_id FROM tracked)" if scope == "tracked" else ""
    with db.connect() as con:
        ms = rows(con, f"""
            SELECT m.*, t.rank, t.price_at_pick,
                   CASE WHEN t.machine_id IS NULL THEN 0 ELSE 1 END AS is_tracked
            FROM machines m LEFT JOIN tracked t ON t.machine_id = m.machine_id {where}""")
        agg = {r["machine_id"]: r for r in rows(con, """
            SELECT machine_id, COUNT(*) samples, SUM(listed) listed_n, SUM(available) avail_n,
                   AVG(CASE WHEN listed=1 THEN utilization END) util,
                   AVG(price_hr) price_avg, MIN(price_hr) price_min, MAX(price_hr) price_max,
                   MIN(ts) first_ts, MAX(ts) last_ts
            FROM snapshots WHERE ts >= ? GROUP BY machine_id""", (lo,))}
        latest = {r["machine_id"]: r for r in rows(con, """
            SELECT s.machine_id, s.ts, s.listed, s.available, s.gpus_available, s.gpus_total,
                   s.price_hr, s.price_per_gpu_hr, s.reliability
            FROM snapshots s JOIN (SELECT machine_id, MAX(id) id FROM snapshots GROUP BY machine_id) x
              ON x.id = s.id""")}
        spark = {}
        for r in con.execute("SELECT machine_id, ts, price_hr, available FROM snapshots"
                             " WHERE ts >= ? ORDER BY machine_id, id", (lo,)):
            spark.setdefault(r[0], []).append([r[1], r[2], r[3]])
    out = []
    for m in ms:
        mid = m["machine_id"]
        a = agg.get(mid, {})
        samples = a.get("samples") or 0
        m.update({
            "samples": samples,
            "utilization": a.get("util"),
            "uptime": (a["listed_n"] / samples) if samples else None,
            "available_pct": (a["avail_n"] / samples) if samples else None,
            "price_avg": a.get("price_avg"), "price_min": a.get("price_min"),
            "price_max": a.get("price_max"),
            "latest": latest.get(mid),
            "spark": downsample(spark.get(mid, []), 60),
        })
        out.append(m)
    out.sort(key=lambda x: (x.get("rank") is None, x.get("rank") or 0, x["machine_id"]))
    return out


def api_machine(mid, window):
    lo = since(window)
    with db.connect() as con:
        m = con.execute("SELECT m.*, t.rank, t.price_at_pick FROM machines m LEFT JOIN tracked t"
                        " ON t.machine_id=m.machine_id WHERE m.machine_id=?", (mid,)).fetchone()
        if not m:
            return None
        series = rows(con, """
            SELECT ts, listed, available, gpus_total, gpus_available, utilization, price_hr,
                   price_per_gpu_hr, price_full_hr, reliability, offers_json
            FROM snapshots WHERE machine_id=? AND ts >= ? ORDER BY id""", (mid, lo))
    return {"machine": dict(m), "series": series}


class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        log.debug(fmt, *args)

    def _send(self, code, body, ctype="application/json"):
        data = body if isinstance(body, bytes) else json.dumps(body, default=str).encode()
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        u = urlparse(self.path)
        qs = {k: v[0] for k, v in parse_qs(u.query).items()}
        window = qs.get("window", "7d")
        try:
            if u.path in ("/", "/index.html", "/app"):
                return self._send(200, (STATIC / "app.html").read_bytes(), "text/html; charset=utf-8")
            if u.path in ("/exact", "/exact.html"):
                return self._send(200, (STATIC / "exact.html").read_bytes(), "text/html; charset=utf-8")
            r = route_v2(u.path, qs)
            if r is not None:
                if isinstance(r, tuple):
                    return self._send(200, r[0], r[1])
                return self._send(200, r)
            if u.path == "/api/summary":
                return self._send(200, api_summary())
            if u.path == "/api/machines":
                return self._send(200, api_machines(window, qs.get("scope", "tracked")))
            if u.path.startswith("/api/machine/"):
                res = api_machine(int(u.path.rsplit("/", 1)[1]), window)
                return self._send(200 if res else 404, res or {"error": "not found"})
            if u.path == "/healthz":
                return self._send(200, {"ok": True})
            return self._send(404, {"error": "not found"})
        except Exception as e:  # pragma: no cover
            log.exception("request failed")
            return self._send(500, {"error": str(e)})


    def do_POST(self):
        u = urlparse(self.path)
        try:
            n = int(self.headers.get("Content-Length") or 0)
            body = json.loads(self.rfile.read(n) or b"{}")
            if u.path == "/api/settings":
                key = body.pop("vast_api_key", None)
                if key is not None and key.strip():
                    config.API_KEY_FILE.parent.mkdir(parents=True, exist_ok=True)
                    config.API_KEY_FILE.write_text(key.strip())
                    os.chmod(config.API_KEY_FILE, 0o600)
                if body.pop("clear_api_key", False):
                    config.API_KEY_FILE.unlink(missing_ok=True)
                out = settings.update(body)
                analysis.clear_cache()
                forecast.clear_cache()
                return self._send(200, settings_public(out))
            if u.path == "/api/alerts/seen":
                alerts.mark_seen()
                return self._send(200, {"ok": True})
            if u.path == "/api/alerts/test":
                url = settings.get("webhook_url")
                if not url:
                    return self._send(400, {"error": "no webhook_url set"})
                alerts.send(url, "info", "Vast tracker test", "Webhook works. You'll get alerts here.")
                return self._send(200, {"ok": True})
            if u.path == "/api/refresh":
                res = market.ingest()
                analysis.clear_cache()
                forecast.clear_cache()
                return self._send(200, {"ok": True, "machines": res and res["machines"]})
            return self._send(404, {"error": "not found"})
        except Exception as e:
            log.exception("POST failed")
            return self._send(500, {"error": str(e)})


def settings_public(s):
    s = dict(s)
    s["api_key_set"] = bool(config.api_key())
    s["api_key_source"] = "env" if config.API_KEY else ("file" if config.api_key() else None)
    return s


EXPORTS = {
    "machines": "SELECT * FROM mkt_state WHERE online=1",
    "focus_obs": "SELECT * FROM focus_obs WHERE ts>=?",
    "events": "SELECT * FROM mkt_events WHERE ts>=?",
    "stats": "SELECT * FROM mkt_stats WHERE ts>=?",
    "my_obs": "SELECT * FROM my_obs WHERE ts>=?",
}


def export_csv(name, window):
    sql = EXPORTS[name]
    buf = io.StringIO()
    w = csv.writer(buf)
    with db.connect() as con:
        cur = con.execute(sql, (analysis.since(window),) if "?" in sql else ())
        w.writerow([d[0] for d in cur.description])
        for r in cur:
            w.writerow(list(r))
    return buf.getvalue().encode()


def route_v2(path, qs):
    gpu = qs.get("gpu") or settings.get("focus_gpu")
    w = qs.get("window", "7d")
    seg = qs.get("seg", "all")
    if path == "/api/v2/overview":
        return {"overview": analysis.overview(), "my": analysis.my_summary(), "ladder": analysis.ladder(),
                "recommendation": analysis.recommend(gpu, "v1", "7d"),
                "alerts": alerts.recent(15), "health": health()}
    if path == "/api/v2/my":
        return analysis.my_summary()
    if path == "/api/v2/pricing":
        sg = qs.get("seg", "v1")
        return {"curve": analysis.demand_curve(gpu, sg, w), "model": analysis.rent_model(gpu, sg, w),
                "recommendation": analysis.recommend(gpu, sg, w),
                "spells": analysis.spells(gpu, qs.get("seg", "v1"), w), "ladder": analysis.ladder()}
    if path == "/api/v2/forecast":
        return forecast.forecast(gpu, seg, qs.get("metric", "util"))
    if path == "/api/v2/forecast/outlook":
        return forecast.outlook(gpu, seg)
    if path == "/api/v2/forecast/models":
        return forecast.all_models(seg)
    if path == "/api/v2/market":
        return analysis.market_series(gpu, seg, w)
    if path == "/api/v2/models":
        return analysis.models_table(qs.get("seg", "all"))
    if path == "/api/v2/factors":
        return analysis.factors(gpu, w)
    if path == "/api/v2/hours":
        return analysis.hour_of_week(gpu, qs.get("window", "30d"))
    if path == "/api/v2/fleet":
        return analysis.fleet(gpu, w)
    if path.startswith("/api/v2/machine/"):
        return analysis.machine_detail(int(path.rsplit("/", 1)[1]), w) or {"error": "not found"}
    if path == "/api/v2/alerts":
        return alerts.recent(int(qs.get("limit", 200)))
    if path == "/api/settings":
        return settings_public(settings.get_all())
    if path == "/api/v2/health":
        return health()
    if path.startswith("/api/export/") and path.endswith(".csv"):
        name = path.rsplit("/", 1)[1][:-4]
        if name in EXPORTS:
            return export_csv(name, qs.get("window", "30d")), "text/csv; charset=utf-8"
    return None


def health():
    with db.connect() as con:
        runs = [dict(r) for r in con.execute("SELECT * FROM market_runs ORDER BY id DESC LIMIT 5")]
        size = sum(os.path.getsize(p) for p in (config.DB_PATH, config.DB_PATH + "-wal") if os.path.exists(p))
    return {"market": market.LAST, "market_runs": runs, "host": hostapi.STATUS, "api_key": bool(config.api_key()),
            "db_mb": round(size / 1e6, 1), "next_run": STATE.get("next_run"),
            "next_market": STATE.get("next_market"), "source": config.FARM_URL,
            "interval_s": config.MARKET_INTERVAL_S}


def serve():
    httpd = ThreadingHTTPServer((config.HOST, config.PORT), Handler)
    log.info("dashboard on http://%s:%d", config.HOST, config.PORT)
    httpd.serve_forever()
