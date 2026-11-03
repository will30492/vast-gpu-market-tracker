"""Alert rules, evaluated after every market run. Stored in the DB and optionally pushed
to a webhook (ntfy.sh topic URL, Discord webhook, or any endpoint accepting JSON)."""
import json
import logging
import urllib.request
from datetime import datetime, timedelta, timezone

from . import analysis, db, settings

log = logging.getLogger("vast.alerts")


def _recent(con, dedupe, hours):
    t = (datetime.now(timezone.utc) - timedelta(hours=hours)).isoformat()
    return con.execute("SELECT 1 FROM alerts WHERE dedupe=? AND ts>=? LIMIT 1", (dedupe, t)).fetchone()


def push(level, kind, title, body, dedupe=None, cooldown_h=6):
    ts = datetime.now(timezone.utc).replace(microsecond=0).isoformat()
    with db.connect() as con:
        if dedupe and _recent(con, dedupe, cooldown_h):
            return False
        con.execute("INSERT INTO alerts(ts, level, kind, title, body, dedupe) VALUES (?,?,?,?,?,?)",
                    (ts, level, kind, title, body, dedupe))
    url = settings.get("webhook_url")
    if url:
        try:
            send(url, level, title, body)
        except Exception as e:
            log.warning("webhook failed: %s", e)
    log.info("ALERT [%s] %s - %s", level, title, body)
    return True


def send(url, level, title, body):
    if "discord.com/api/webhooks" in url or "discordapp.com/api/webhooks" in url:
        data, headers = json.dumps({"content": f"**{title}**\n{body}"}).encode(), {"Content-Type": "application/json"}
    elif "ntfy" in url:
        data = body.encode()
        headers = {"Title": title.encode("ascii", "ignore").decode(),
                   "Priority": {"critical": "5", "warning": "4"}.get(level, "3"), "Tags": "gpu"}
    else:
        data, headers = json.dumps({"level": level, "title": title, "body": body}).encode(), {"Content-Type": "application/json"}
    req = urllib.request.Request(url, data=data, headers=headers, method="POST")
    urllib.request.urlopen(req, timeout=15).read()


def fmt_h(h):
    return f"{h:.1f} h" if h < 48 else f"{h / 24:.1f} days"


def evaluate(result):
    """result = market.ingest() return value."""
    if not result or result.get("bootstrap"):
        return
    s = settings.get_all()
    take = float(s["host_take"])
    gpu = s["focus_gpu"]
    my = settings.my_ids()
    now = datetime.now(timezone.utc)
    ev_by_m = {}
    for e in result["events"]:
        ev_by_m.setdefault(e[1], []).append(e)
    with db.connect() as con:
        for mid in my:
            st = con.execute("SELECT * FROM mkt_state WHERE machine_id=?", (mid,)).fetchone()
            for e in ev_by_m.get(mid, []):
                kind, old, new, price = e[3], e[4], e[5], e[6]
                if kind == "rent":
                    push("good", "my_rent", f"m:{mid} rented",
                         f"{int(new)}/{e[7]} GPU rented at ${price:.3f}/hr (you earn ≈ ${price * take:.3f}/hr per GPU).")
                elif kind == "release":
                    last = con.execute("SELECT ts FROM mkt_events WHERE machine_id=? AND kind='rent' AND ts<?"
                                       " ORDER BY ts DESC LIMIT 1", (mid, e[0])).fetchone()
                    dur = ((datetime.fromisoformat(e[0]) - datetime.fromisoformat(last[0])).total_seconds() / 3600
                           if last else None)
                    push("info", "my_release", f"m:{mid} rental ended",
                         f"Now {int(new)}/{e[7]} GPUs rented." + (f" Rental lasted {fmt_h(dur)}, ≈ ${dur * price * take:.2f} earned." if dur else ""))
                elif kind == "vanish":
                    push("critical", "my_offline", f"m:{mid} disappeared from the market",
                         "Your machine is no longer listed on Vast (offline, unlisted, or offer expired). Check it now.",
                         dedupe=f"offline:{mid}", cooldown_h=2)
                elif kind in ("appear", "return"):
                    push("good", "my_online", f"m:{mid} is listed again", "Your machine is back on the market.")
                elif kind == "price":
                    push("info", "my_price", f"m:{mid} price changed",
                         f"${old:.3f} → ${new:.3f}/hr renter price (≈ ${new * take:.3f} to you).")
            if not st:
                continue
            st = dict(st)
            if st["online"] and not st["rented"]:
                last = con.execute("SELECT ts FROM mkt_events WHERE machine_id=? AND kind IN ('release','appear','return')"
                                   " ORDER BY ts DESC LIMIT 1", (mid,)).fetchone()
                first = con.execute("SELECT MIN(ts) FROM my_obs WHERE machine_id=?", (mid,)).fetchone()[0]
                start = last[0] if last else first
                if start:
                    idle_h = (now - datetime.fromisoformat(start)).total_seconds() / 3600
                    lim = float(s["idle_alert_hours"])
                    if idle_h >= lim:
                        lad = analysis.ladder()
                        best = analysis.recommend(gpu, "v1", "7d")
                        hint = (f" Data suggests ≈ ${best['price']:.2f}/hr renter price (set ${best['host_price']:.2f} in Vast)."
                                if best else "")
                        push("warning", "my_idle", f"m:{mid} idle for {fmt_h(idle_h)}",
                             f"{lad.get('cheaper_available') or 0} comparable GPUs are available cheaper than your "
                             f"${st['price_gpu']:.3f}/hr.{hint}", dedupe=f"idle:{mid}", cooldown_h=max(lim, 6))
            if st["online"] and st["reliability"] is not None:
                prev = con.execute("SELECT reliability FROM my_obs WHERE machine_id=? AND ts<=? AND reliability IS NOT NULL"
                                   " ORDER BY ts DESC LIMIT 1", (mid, (now - timedelta(hours=24)).isoformat())).fetchone()
                if prev and prev[0] and st["reliability"] < prev[0] - 0.005:
                    push("warning", "my_reliability", f"m:{mid} reliability dropping",
                         f"{prev[0] * 100:.2f}% → {st['reliability'] * 100:.2f}% in 24h. Reliability affects search ranking.",
                         dedupe=f"rel:{mid}", cooldown_h=24)
            # undercut: many new cheaper available competitors since an hour ago
            rows = con.execute("SELECT cheaper_avail FROM my_obs WHERE machine_id=? ORDER BY ts DESC LIMIT 13",
                               (mid,)).fetchall()
            if len(rows) >= 13 and rows[0][0] is not None and rows[-1][0] is not None and \
                    rows[0][0] - rows[-1][0] >= 5 and not st["rented"]:
                push("warning", "undercut", "Competitors undercutting you",
                     f"Available GPUs cheaper than yours went {rows[-1][0]} → {rows[0][0]} in the last hour.",
                     dedupe=f"undercut:{mid}", cooldown_h=6)

        # market moves for the focus GPU (24h)
        cur = con.execute("SELECT * FROM mkt_stats WHERE gpu_name=? AND segment='all' ORDER BY ts DESC LIMIT 1",
                          (gpu,)).fetchone()
        old = con.execute("SELECT * FROM mkt_stats WHERE gpu_name=? AND segment='all' AND ts<=? ORDER BY ts DESC LIMIT 1",
                          (gpu, (now - timedelta(hours=24)).isoformat())).fetchone()
    if cur and old and old["p50"] and old["util"] is not None:
        dp = (cur["p50"] - old["p50"]) / old["p50"] * 100
        if abs(dp) >= float(s["market_move_pct"]):
            push("info", "market_price", f"{gpu} median price {'up' if dp > 0 else 'down'} {abs(dp):.1f}% in 24h",
                 f"${old['p50']:.3f} → ${cur['p50']:.3f}/hr.", dedupe=f"mprice:{'up' if dp > 0 else 'down'}", cooldown_h=12)
        du = (cur["util"] - old["util"]) * 100
        if abs(du) >= float(s["util_move_pts"]):
            push("info", "market_util", f"{gpu} demand {'up' if du > 0 else 'down'} {abs(du):.1f} pts in 24h",
                 f"Utilisation {old['util'] * 100:.1f}% → {cur['util'] * 100:.1f}%.", dedupe=f"mutil:{'up' if du > 0 else 'down'}",
                 cooldown_h=12)


def recent(limit=100):
    with db.connect() as con:
        return [dict(r) for r in con.execute("SELECT * FROM alerts ORDER BY id DESC LIMIT ?", (limit,))]


def mark_seen():
    with db.connect() as con:
        con.execute("UPDATE alerts SET seen=1 WHERE seen=0")
