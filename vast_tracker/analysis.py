"""Analytics over the whole-market data. Every function returns plain JSON-able dicts."""
import json
import statistics
import time
from datetime import datetime, timedelta, timezone
from functools import wraps
from zoneinfo import ZoneInfo

from . import config, db, settings

WINDOWS = {"6h": 6, "24h": 24, "3d": 72, "7d": 168, "14d": 336, "30d": 720, "90d": 2160}
_cache = {}


def cached(ttl=60):
    def deco(fn):
        @wraps(fn)
        def wrap(*a):
            k = (fn.__name__, a)
            hit = _cache.get(k)
            if hit and time.time() - hit[0] < ttl:
                return hit[1]
            v = fn(*a)
            _cache[k] = (time.time(), v)
            return v
        return wrap
    return deco


def clear_cache():
    _cache.clear()


def since(window):
    h = WINDOWS.get(window)
    if not h:
        return "0000"
    return (datetime.now(timezone.utc) - timedelta(hours=h)).replace(microsecond=0).isoformat()


def rows(con, sql, args=()):
    return [dict(r) for r in con.execute(sql, args)]


def seg_sql(seg, alias="s"):
    if seg == "v1":
        return f" AND {alias}.verified=1 AND {alias}.num_gpus<=2"
    if seg == "verified":
        return f" AND {alias}.verified=1"
    return ""


def cfg():
    s = settings.get_all()
    take = float(s["host_take"])
    kwh = float(s["electricity_kwh"])
    return s, take, kwh * float(s["watts_rented"]) / 1000, kwh * float(s["watts_idle"]) / 1000


# ------------------------------------------------------------------ market time series
@cached(60)
def market_series(gpu, seg, window):
    lo = since(window)
    hourly = WINDOWS.get(window, 99999) > 168
    with db.connect() as con:
        if hourly:
            data = rows(con, """
                SELECT substr(ts,1,13)||':00:00+00:00' ts, AVG(gpus) gpus, AVG(rented) rented, AVG(util) util,
                       AVG(machines) machines, AVG(p10) p10, AVG(p25) p25, AVG(p50) p50, AVG(p75) p75, AVG(p90) p90,
                       AVG(r_p10) r_p10, AVG(r_p50) r_p50, AVG(r_p90) r_p90, AVG(a_p10) a_p10, AVG(a_p25) a_p25,
                       AVG(a_p50) a_p50, AVG(a_min) a_min
                FROM mkt_stats WHERE gpu_name=? AND segment=? AND ts>=? GROUP BY substr(ts,1,13) ORDER BY 1""",
                        (gpu, seg, lo))
            ev = rows(con, """SELECT substr(ts,1,13)||':00:00+00:00' ts, SUM(kind='rent') rents,
                              SUM(kind='release') releases, SUM(kind IN ('appear','return')) appears,
                              SUM(kind='vanish') vanishes FROM mkt_events
                              WHERE gpu_name=? AND ts>=? GROUP BY substr(ts,1,13) ORDER BY 1""", (gpu, lo))
        else:
            data = rows(con, "SELECT * FROM mkt_stats WHERE gpu_name=? AND segment=? AND ts>=? ORDER BY ts",
                        (gpu, seg, lo))
            ev = rows(con, """SELECT substr(ts,1,13)||':00:00+00:00' ts, SUM(kind='rent') rents,
                              SUM(kind='release') releases, SUM(kind IN ('appear','return')) appears,
                              SUM(kind='vanish') vanishes FROM mkt_events
                              WHERE gpu_name=? AND ts>=? GROUP BY substr(ts,1,13) ORDER BY 1""", (gpu, lo))
    return {"series": data, "events_hourly": ev, "hourly": hourly}


def _nearest(con, gpu, seg, target_iso):
    return con.execute("SELECT * FROM mkt_stats WHERE gpu_name=? AND segment=? AND ts<=? ORDER BY ts DESC LIMIT 1",
                       (gpu, seg, target_iso)).fetchone()


@cached(60)
def models_table(seg="all"):
    s, take, _, _ = cfg()
    street = s.get("street_prices") or {}
    with db.connect() as con:
        last = con.execute("SELECT ts FROM mkt_stats WHERE ts >= ? GROUP BY ts HAVING COUNT(*) > 5"
                           " ORDER BY ts DESC LIMIT 1", (since("24h"),)).fetchone()
        last = last[0] if last else con.execute("SELECT MAX(ts) FROM mkt_stats").fetchone()[0]
        if not last:
            return {"ts": None, "models": []}
        now = rows(con, "SELECT * FROM mkt_stats WHERE ts=? AND segment=?", (last, seg))
        t = datetime.fromisoformat(last)
        d1 = {r["gpu_name"]: dict(r) for r in rows(con, """
            SELECT m.* FROM mkt_stats m JOIN (SELECT gpu_name, MAX(ts) ts FROM mkt_stats
              WHERE segment=? AND ts<=? GROUP BY gpu_name) x ON x.gpu_name=m.gpu_name AND x.ts=m.ts
            WHERE m.segment=?""", (seg, (t - timedelta(hours=24)).isoformat(), seg))}
        d7 = {r["gpu_name"]: dict(r) for r in rows(con, """
            SELECT m.* FROM mkt_stats m JOIN (SELECT gpu_name, MAX(ts) ts FROM mkt_stats
              WHERE segment=? AND ts<=? GROUP BY gpu_name) x ON x.gpu_name=m.gpu_name AND x.ts=m.ts
            WHERE m.segment=?""", (seg, (t - timedelta(days=7)).isoformat(), seg))}
        rents24 = {r["gpu_name"]: r["n"] for r in rows(con, """SELECT gpu_name, COUNT(*) n FROM mkt_events
            WHERE kind='rent' AND ts>=? GROUP BY gpu_name""", ((t - timedelta(hours=24)).isoformat(),))}
        first = con.execute("SELECT MIN(ts) FROM mkt_stats").fetchone()[0]
    out = []
    for r in now:
        g = r["gpu_name"]
        price = r["r_p50"] or r["p50"] or 0
        earn_day = price * take * (r["util"] or 0) * 24
        a, b = d1.get(g), d7.get(g)
        sp = street.get(g)
        out.append({**r, "earn_gpu_day": round(earn_day, 3),
                    "util_24h_ago": a and a["util"], "p50_24h_ago": a and a["p50"], "gpus_24h_ago": a and a["gpus"],
                    "util_7d_ago": b and b["util"], "p50_7d_ago": b and b["p50"], "gpus_7d_ago": b and b["gpus"],
                    "rents_24h": rents24.get(g, 0), "street_price": sp,
                    "payback_days": round(sp / earn_day, 0) if sp and earn_day > 0 else None})
    out.sort(key=lambda x: -(x["gpus"] or 0))
    return {"ts": last, "first_ts": first, "models": out, "host_take": take}


# ------------------------------------------------------------------ pricing
BUCKET = 0.02


@cached(120)
def demand_curve(gpu, seg, window):
    s, take, e_r, e_i = cfg()
    lo = since(window)
    with db.connect() as con:
        data = rows(con, f"""
            SELECT CAST(f.price_gpu/{BUCKET} AS INT) b, SUM(f.num_gpus) g, SUM(f.rented) r,
                   COUNT(DISTINCT f.machine_id) m, COUNT(*) n
            FROM focus_obs f JOIN mkt_state s ON s.machine_id=f.machine_id
            WHERE s.gpu_name=? AND f.ts>=? AND f.price_gpu>0 AND f.price_gpu<3 {seg_sql(seg)}
            GROUP BY b ORDER BY b""", (gpu, lo))
        span = con.execute("SELECT MIN(ts), MAX(ts), COUNT(DISTINCT ts) FROM focus_obs WHERE ts>=?", (lo,)).fetchone()
    buckets = []
    for d in data:
        p = (d["b"] + 0.5) * BUCKET
        occ = d["r"] / d["g"] if d["g"] else 0
        buckets.append({"price": round(p, 3), "host_price": round(p * take, 3), "gpu_obs": d["g"],
                        "machines": d["m"], "occupancy": round(occ, 4),
                        "renter_rev_hr": round(p * occ, 4), "host_rev_hr": round(p * take * occ, 4),
                        "profit_hr": round(occ * (p * take - e_r) - (1 - occ) * e_i, 4)})
    # smooth occupancy over neighbouring buckets (weighted by observations) before choosing
    snaps = max(1, span[2] or 1)
    min_obs = max(10, snaps * 3)         # at least ~3 GPUs on average in the bucket
    for i, b in enumerate(buckets):
        nb = buckets[max(0, i - 2): i + 3]
        g = sum(x["gpu_obs"] for x in nb)
        occ = sum(x["occupancy"] * x["gpu_obs"] for x in nb) / g if g else 0
        b["occ_smooth"] = round(occ, 4)
        b["profit_smooth"] = round(occ * (b["price"] * take - e_r) - (1 - occ) * e_i, 4)
        b["eligible"] = b["gpu_obs"] >= min_obs and b["machines"] >= 5
    elig = [b for b in buckets if b["eligible"]]
    best = max(elig, key=lambda b: b["profit_smooth"]) if elig else None
    # a "safe" price: the highest price that still keeps smoothed occupancy >= 80%
    safe = max((b for b in elig if b["occ_smooth"] >= 0.8), key=lambda b: b["price"], default=None)
    return {"buckets": buckets, "best": best, "safe": safe, "bucket": BUCKET, "host_take": take,
            "elec_rented_hr": round(e_r, 4), "elec_idle_hr": round(e_i, 4),
            "span": {"from": span[0], "to": span[1], "snapshots": span[2]}}


@cached(120)
def rent_model(gpu, seg, window):
    """Demand model that is not fooled by hosts raising prices on already-rented boxes.

    For each price bucket:  wait W(p) = idle GPU-hours at p / GPUs rented at p
    Average rental length D (Little's law) = mean GPUs rented / GPUs rented per hour.
    Modeled occupancy for one more GPU listed at p:  occ(p) = D / (D + W(p))."""
    s, take, e_r, e_i = cfg()
    lo = since(window)
    width = 0.04
    step_h = config.FOCUS_OBS_EVERY_S / 3600
    with db.connect() as con:
        idle = {r["b"]: r for r in rows(con, f"""
            SELECT CAST(f.price_gpu/{width} AS INT) b, SUM(f.num_gpus-f.rented)*{step_h} idle_h,
                   COUNT(DISTINCT f.machine_id) m
            FROM focus_obs f JOIN mkt_state s ON s.machine_id=f.machine_id
            WHERE s.gpu_name=? AND f.ts>=? AND f.price_gpu>0 {seg_sql(seg)} GROUP BY b""", (gpu, lo))}
        rents = {r["b"]: r for r in rows(con, f"""
            SELECT CAST(e.price_gpu/{width} AS INT) b, SUM(e.new-e.old) g, COUNT(DISTINCT e.machine_id) m
            FROM mkt_events e JOIN mkt_state s ON s.machine_id=e.machine_id
            WHERE e.gpu_name=? AND e.kind='rent' AND e.ts>=? {seg_sql(seg)} GROUP BY b""", (gpu, lo))}
        tot = con.execute(f"""SELECT AVG(r) FROM (SELECT f.ts, SUM(f.rented) r FROM focus_obs f
                              JOIN mkt_state s ON s.machine_id=f.machine_id
                              WHERE s.gpu_name=? AND f.ts>=? {seg_sql(seg)} GROUP BY f.ts)""", (gpu, lo)).fetchone()[0]
        ev_span = con.execute("SELECT MIN(ts), MAX(ts) FROM market_runs WHERE ok=1 AND ts>=?", (lo,)).fetchone()
        nrent = con.execute(f"""SELECT SUM(e.new-e.old) FROM mkt_events e JOIN mkt_state s ON s.machine_id=e.machine_id
                                WHERE e.gpu_name=? AND e.kind='rent' AND e.ts>=? {seg_sql(seg)}""", (gpu, lo)).fetchone()[0]
    hours = 0
    if ev_span[0] and ev_span[1]:
        hours = (datetime.fromisoformat(ev_span[1]) - datetime.fromisoformat(ev_span[0])).total_seconds() / 3600
    rate = (nrent or 0) / hours if hours > 0 else None
    D = (tot / rate) if tot and rate else None
    out = []
    for b in sorted(set(idle) | set(rents)):
        p = (b + .5) * width
        ih = (idle.get(b) or {}).get("idle_h") or 0
        rg = (rents.get(b) or {}).get("g") or 0
        W = ih / rg if rg else None
        occ = D / (D + W) if (D and W is not None) else (1.0 if D and rg and not ih else None)
        out.append({"price": round(p, 3), "host_price": round(p * take, 3), "idle_gpu_h": round(ih, 1),
                    "rentals": rg, "wait_h": round(W, 2) if W is not None else None,
                    "occ_model": round(occ, 4) if occ is not None else None,
                    "profit_hr": round(occ * (p * take - e_r) - (1 - occ) * e_i, 4) if occ is not None else None,
                    "eligible": rg >= 3 and ih >= 2 and p < 3})
    elig = [b for b in out if b["eligible"] and b["profit_hr"] is not None]
    best = max(elig, key=lambda b: b["profit_hr"]) if elig else None
    return {"buckets": out, "best": best, "avg_rental_h": round(D, 2) if D else None,
            "rent_gpus_per_h": round(rate, 2) if rate else None, "hours_observed": round(hours, 2),
            "enough": bool(best) and hours >= 6, "bucket": width}


def recommend(gpu, seg, window):
    """Pick the most trustworthy recommendation available."""
    rm = rent_model(gpu, seg, window)
    if rm["enough"]:
        b = rm["best"]
        return {"method": "rent-rate model", "price": b["price"], "host_price": b["host_price"],
                "occ": b["occ_model"], "profit_hr": b["profit_hr"], "confidence":
                    "good" if rm["hours_observed"] >= 72 else "fair" if rm["hours_observed"] >= 24 else "early"}
    dc = demand_curve(gpu, seg, window)
    b = dc.get("safe") or dc.get("best")
    if not b:
        return None
    return {"method": "snapshot occupancy (early estimate)", "price": b["price"], "host_price": b["host_price"],
            "occ": b["occ_smooth"], "profit_hr": b["profit_smooth"], "confidence": "early"}


@cached(120)
def spells(gpu, seg, window):
    """Idle time before the next rental (by price) and rental durations, from rent/release events.
    Restricted to 1-2 GPU machines so a spell means 'the box sat empty' / 'one rental'."""
    lo = since(window)
    with db.connect() as con:
        ev = rows(con, f"""
            SELECT e.machine_id, e.ts, e.kind, e.old, e.new, e.price_gpu, e.num_gpus
            FROM mkt_events e JOIN mkt_state s ON s.machine_id=e.machine_id
            WHERE e.gpu_name=? AND e.ts>=? AND e.kind IN ('rent','release','appear','return','vanish')
              AND s.num_gpus<=2 {seg_sql(seg)} ORDER BY e.machine_id, e.ts""", (gpu, lo))
    idle, rent = [], []
    open_idle = open_rent = 0
    cur = None
    st = {}
    for e in ev:
        if e["machine_id"] != cur:
            cur, st = e["machine_id"], {}
        t = datetime.fromisoformat(e["ts"]).timestamp()
        k = e["kind"]
        if k in ("release", "appear", "return") and (e["new"] or 0) == 0:
            if "rent_start" in st and k == "release":
                rent.append((t - st.pop("rent_start")) / 3600)
            st["idle_start"], st["idle_price"] = t, e["price_gpu"]
        elif k == "rent":
            if "idle_start" in st:
                idle.append(((t - st.pop("idle_start")) / 3600, st.pop("idle_price")))
            if (e["old"] or 0) == 0:
                st["rent_start"] = t
        elif k == "vanish":
            st = {}
    width = 0.05
    by = {}
    for hrs, p in idle:
        if p is None:
            continue
        by.setdefault(int(p / width), []).append(hrs)
    idle_b = [{"price": round((b + .5) * width, 3), "n": len(v), "median_h": round(statistics.median(v), 2),
               "p75_h": round(sorted(v)[int(len(v) * .75)], 2)} for b, v in sorted(by.items()) if len(v) >= 3]
    bins = [(0, 1, "<1h"), (1, 3, "1-3h"), (3, 6, "3-6h"), (6, 12, "6-12h"), (12, 24, "12-24h"),
            (24, 72, "1-3d"), (72, 168, "3-7d"), (168, 1e9, ">7d")]
    hist = [{"label": l, "n": sum(1 for x in rent if a <= x < b)} for a, b, l in bins]
    return {"idle_by_price": idle_b, "idle_n": len(idle),
            "idle_median_h": round(statistics.median([x for x, _ in idle]), 2) if idle else None,
            "rental_n": len(rent), "rental_median_h": round(statistics.median(rent), 2) if rent else None,
            "rental_mean_h": round(sum(rent) / len(rent), 2) if rent else None, "rental_hist": hist,
            "note": "Completed spells only, inside the window - long rentals are under-counted until the window is long."}


@cached(300)
def hour_of_week(gpu, window):
    lo = since(window)
    tz = ZoneInfo(config.TIMEZONE)
    rent = [[0] * 24 for _ in range(7)]
    util = [[[] for _ in range(24)] for _ in range(7)]
    with db.connect() as con:
        for (ts,) in con.execute("SELECT ts FROM mkt_events WHERE gpu_name=? AND kind='rent' AND ts>=?", (gpu, lo)):
            d = datetime.fromisoformat(ts).astimezone(tz)
            rent[d.weekday()][d.hour] += 1
        for ts, u in con.execute("SELECT ts, util FROM mkt_stats WHERE gpu_name=? AND segment='all' AND ts>=?",
                                 (gpu, lo)):
            d = datetime.fromisoformat(ts).astimezone(tz)
            util[d.weekday()][d.hour].append(u)
        days = con.execute("SELECT (julianday(MAX(ts))-julianday(MIN(ts))) FROM mkt_stats WHERE ts>=?",
                           (lo,)).fetchone()[0] or 0
    um = [[round(sum(c) / len(c), 4) if c else None for c in row] for row in util]
    # quietest 3-hour block (fewest rentals start) = best maintenance window
    best, bscore = None, None
    for dw in range(7):
        for h in range(24):
            cells = [((dw * 24 + h + k) // 24 % 7, (h + k) % 24) for k in range(3)]
            sc = sum(rent[a][b] for a, b in cells)
            if any(um[a][b] is None for a, b in cells):
                continue
            if bscore is None or sc < bscore:
                best, bscore = (dw, h), sc
    return {"rents": rent, "util": um, "days_covered": round(days, 2), "tz": config.TIMEZONE,
            "maintenance": {"weekday": best[0], "hour": best[1]} if best else None}


@cached(300)
def factors(gpu, window):
    s, take, _, _ = cfg()
    lo = since(window)
    my = set(settings.my_ids())
    with db.connect() as con:
        ms = rows(con, """
            SELECT s.*, SUM(f.num_gpus) g, SUM(f.rented) r, AVG(f.price_gpu) avgp, COUNT(f.ts) n
            FROM mkt_state s JOIN focus_obs f ON f.machine_id=s.machine_id
            WHERE s.gpu_name=? AND f.ts>=? GROUP BY s.machine_id""", (gpu, lo))
    if not ms:
        return {"factors": [], "machines": 0}
    # price-only expectation: occupancy of the machine's price bucket across the whole market
    pb = {}
    for m in ms:
        b = int((m["avgp"] or 0) / 0.04)
        x = pb.setdefault(b, [0, 0])
        x[0] += m["g"]
        x[1] += m["r"]
    for m in ms:
        b = int((m["avgp"] or 0) / 0.04)
        m["exp_r"] = m["g"] * (pb[b][1] / pb[b][0] if pb[b][0] else 0)
    now = time.time()

    def bucket(v, edges, fmt):
        if v is None:
            return "unknown"
        for i, e in enumerate(edges):
            if v < e:
                return fmt(edges[i - 1] if i else None, e)
        return fmt(edges[-1], None)

    def rng(unit):
        return lambda a, b: (f"< {b}{unit}" if a is None else f"≥ {a}{unit}" if b is None else f"{a}–{b}{unit}")

    defs = [
        ("Verification", lambda m: "verified" if m["verified"] else "unverified"),
        ("Hosting", lambda m: "datacenter" if m["datacenter"] else "community"),
        ("GPUs per machine", lambda m: bucket(m["num_gpus"], [2, 3, 5, 9], lambda a, b: "1" if a is None else f"{a}" if b == a + 1 else f"{a}–{b - 1}" if b else f"{a}+")),
        ("Reliability", lambda m: bucket((m["reliability"] or 0) * 100, [90, 95, 98, 99, 99.5], rng("%"))),
        ("Download speed", lambda m: bucket(m["inet_down"], [100, 500, 1000, 2500], rng(" Mbps"))),
        ("Upload speed", lambda m: bucket(m["inet_up"], [100, 500, 1000, 2500], rng(" Mbps"))),
        ("System RAM per GPU", lambda m: bucket((m["cpu_ram_gb"] or 0) / m["num_gpus"], [32, 64, 128], rng(" GB"))),
        ("CPU threads per GPU", lambda m: bucket((m["cpu_cores"] or 0) / m["num_gpus"], [8, 16, 32], rng(""))),
        ("Disk per GPU", lambda m: bucket((m["disk_space_gb"] or 0) / m["num_gpus"], [250, 500, 1000, 2000], rng(" GB"))),
        ("PCIe bandwidth", lambda m: bucket(m["pcie_bw"], [8, 16, 25], rng(" GB/s"))),
        ("Offer end date", lambda m: bucket(((m["end_date"] or now) - now) / 86400, [7, 30, 90], rng(" days"))),
        ("Static IP", lambda m: "yes" if m["static_ip"] else "no"),
        ("Open ports", lambda m: bucket(m["ports"], [10, 100, 1000], rng(""))),
        ("Price $/GPU/hr", lambda m: bucket(m["avgp"], [0.3, 0.35, 0.4, 0.45, 0.5, 0.6, 0.8], rng(""))),
        ("Country", lambda m: m["country"] or "unknown"),
    ]
    out = []
    for name, fn in defs:
        groups = {}
        for m in ms:
            groups.setdefault(fn(m), []).append(m)
        items = []
        for label, gm in groups.items():
            g = sum(m["g"] for m in gm)
            r = sum(m["r"] for m in gm)
            er = sum(m["exp_r"] for m in gm)
            prices = sorted(m["avgp"] for m in gm if m["avgp"])
            items.append({"label": label, "machines": len(gm), "gpus": sum(m["num_gpus"] for m in gm),
                          "occupancy": round(r / g, 4) if g else None,
                          "lift": round((r - er) / g, 4) if g else None,
                          "median_price": round(prices[len(prices) // 2], 3) if prices else None,
                          "mine": any(m["machine_id"] in my for m in gm)})
        if name == "Country":
            items.sort(key=lambda x: -x["machines"])
            items = items[:15]
        else:
            def key(x):
                lab = x["label"]
                import re
                nums = re.findall(r"[\d.]+", lab)
                first = float(nums[0]) if nums else 0
                return (0 if lab.startswith("<") else 2 if lab.startswith("≥") or lab.endswith("+") else 1, first, lab)
            items.sort(key=key)
        out.append({"factor": name, "items": items})
    return {"factors": out, "machines": len(ms), "window": window}


# ------------------------------------------------------------------ competition / my machine
def comp_filter(me):
    if me:
        return " AND gpu_name=? AND verified=? AND ((num_gpus<=2)=?)", [me["gpu_name"], me["verified"], 1 if me["num_gpus"] <= 2 else 0]
    return " AND gpu_name=? AND verified=1 AND num_gpus<=2", [settings.get("focus_gpu")]


@cached(30)
def ladder(limit=60):
    my = settings.my_ids()
    with db.connect() as con:
        me = con.execute("SELECT * FROM mkt_state WHERE machine_id=? AND online=1", (my[0],)).fetchone() if my else None
        me = dict(me) if me else None
        f, args = comp_filter(me)
        avail = rows(con, f"""SELECT machine_id, host_id, num_gpus, rented, price_gpu, reliability, geolocation,
                              inet_down, inet_up, cpu_ram_gb, disk_space_gb, datacenter, verified, changed_at
                              FROM mkt_state WHERE online=1 AND num_gpus>rented {f} ORDER BY price_gpu LIMIT ?""",
                     (*args, limit))
        counts = con.execute(f"""SELECT SUM(num_gpus-rented), SUM(rented), SUM(num_gpus) FROM mkt_state
                                 WHERE online=1 {f}""", args).fetchone()
        below = None
        if me:
            below = con.execute(f"""SELECT SUM(num_gpus-rented), SUM(rented) FROM mkt_state WHERE online=1
                                    AND price_gpu < ? AND machine_id != ? {f}""",
                                (me["price_gpu"] - 1e-9, me["machine_id"], *args)).fetchone()
    return {"me": me, "available": avail, "comp_avail_gpus": counts[0], "comp_rented_gpus": counts[1],
            "comp_total_gpus": counts[2],
            "cheaper_available": below[0] if below else None, "cheaper_rented": below[1] if below else None,
            "comparable": "same GPU, same verification, " + ("1-2 GPU machines" if not me or me["num_gpus"] <= 2 else "3+ GPU machines")}


def _integrate(obs, take, e_r, e_i, step_cap):
    """Sum earnings/electricity over consecutive my_obs rows (time-weighted)."""
    rev = elec = rented_h = listed_h = total_h = 0.0
    for a, b in zip(obs, obs[1:]):
        dt = (datetime.fromisoformat(b["ts"]) - datetime.fromisoformat(a["ts"])).total_seconds() / 3600
        dt = min(dt, step_cap)
        total_h += dt
        if a["listed"]:
            listed_h += dt
            frac = (a["rented"] or 0) / (a["num_gpus"] or 1)
            rented_h += frac * dt
            rev += (a["rented"] or 0) * (a["price_gpu"] or 0) * take * dt
            elec += dt * (frac * e_r + (1 - frac) * e_i)
        else:
            elec += dt * e_i
    return {"host_revenue": round(rev, 3), "electricity": round(elec, 3), "net": round(rev - elec, 3),
            "util": round(rented_h / listed_h, 4) if listed_h else None,
            "uptime": round(listed_h / total_h, 4) if total_h else None, "hours": round(total_h, 2)}


@cached(30)
def my_summary():
    s, take, e_r, e_i = cfg()
    ids = settings.my_ids()
    cap = config.MARKET_INTERVAL_S / 3600 * 2.5
    out = []
    with db.connect() as con:
        for mid in ids:
            st = con.execute("SELECT * FROM mkt_state WHERE machine_id=?", (mid,)).fetchone()
            st = dict(st) if st else None
            periods = {}
            for w in ("24h", "7d", "30d", "all"):
                obs = rows(con, "SELECT * FROM my_obs WHERE machine_id=? AND ts>=? ORDER BY ts", (mid, since(w)))
                periods[w] = _integrate(obs, take, e_r, e_i, cap)
            series = rows(con, """SELECT ts, listed, rented, num_gpus, price_gpu, reliability, cheaper_avail, pct_rank
                                  FROM my_obs WHERE machine_id=? AND ts>=? ORDER BY ts""", (mid, since("30d")))
            evs = rows(con, """SELECT ts, kind, old, new, price_gpu FROM mkt_events WHERE machine_id=?
                               ORDER BY ts DESC LIMIT 100""", (mid,))
            last_rent = next((e for e in evs if e["kind"] == "rent"), None)
            last_release = next((e for e in evs if e["kind"] in ("release", "appear", "return")), None)
            host = con.execute("SELECT * FROM host_obs WHERE machine_id=? ORDER BY ts DESC LIMIT 1", (mid,)).fetchone()
            earn = rows(con, "SELECT * FROM earnings_daily WHERE machine_id IN (?, 0) ORDER BY day", (mid,))
            out.append({"machine_id": mid, "state": st, "periods": periods, "series": series, "events": evs,
                        "rented_since": last_rent["ts"] if st and st["rented"] and last_rent else None,
                        "idle_since": (last_release["ts"] if last_release else None) if st and not st["rented"] else None,
                        "host": dict(host) if host else None, "earnings_daily": earn})
    # projections from the best available utilisation window
    for m in out:
        p = m["periods"]
        base = p["7d"] if p["7d"]["hours"] >= 24 else p["24h"] if p["24h"]["hours"] >= 2 else p["all"]
        hrs = base["hours"] or 0
        if hrs:
            month_rev = base["host_revenue"] / hrs * 720
            month_elec = base["electricity"] / hrs * 720
            month_net = month_rev - month_elec - float(s["monthly_fixed"])
            hw = float(s["hardware_cost"] or 0)
            m["projection"] = {"basis_hours": hrs, "month_revenue": round(month_rev, 2),
                               "month_electricity": round(month_elec, 2), "month_fixed": float(s["monthly_fixed"]),
                               "month_net": round(month_net, 2), "year_net": round(month_net * 12, 2),
                               "payback_months": round(hw / month_net, 1) if hw and month_net > 0 else None}
        else:
            m["projection"] = None
    return {"machines": out, "host_take": take, "settings": {k: s[k] for k in ("hardware_cost", "hardware_start",
                                                                                "electricity_kwh", "watts_rented",
                                                                                "watts_idle", "monthly_fixed")}}


# ------------------------------------------------------------------ fleet / machine explorer
@cached(60)
def fleet(gpu, window):
    lo = since(window)
    with db.connect() as con:
        ms = rows(con, """
            SELECT s.machine_id, s.host_id, s.num_gpus, s.rented, s.price_gpu, s.reliability, s.verified,
                   s.datacenter, s.geolocation, s.country, s.inet_down, s.inet_up, s.cpu_name, s.cpu_cores,
                   s.cpu_ram_gb, s.disk_space_gb, s.pcie_bw, s.end_date, s.online, s.first_seen, s.last_seen,
                   s.min_bid_gpu, s.static_ip
            FROM mkt_state s WHERE s.gpu_name=? AND (s.online=1 OR s.last_seen>=?)""", (gpu, lo))
        util = {r["machine_id"]: r for r in rows(con, """
            SELECT machine_id, SUM(rented)*1.0/SUM(num_gpus) util, COUNT(*) n, MIN(price_gpu) pmin, MAX(price_gpu) pmax
            FROM focus_obs WHERE ts>=? GROUP BY machine_id""", (lo,))}
        nsnap = con.execute("SELECT COUNT(DISTINCT ts) FROM focus_obs WHERE ts>=?", (lo,)).fetchone()[0] or 1
        ev = {r["machine_id"]: r for r in rows(con, """
            SELECT machine_id, SUM(kind='rent') rents, SUM(kind='price') price_changes FROM mkt_events
            WHERE gpu_name=? AND ts>=? GROUP BY machine_id""", (gpu, lo))}
    for m in ms:
        u = util.get(m["machine_id"], {})
        m["util"] = u.get("util")
        m["uptime"] = round(u.get("n", 0) / nsnap, 4)
        m["pmin"], m["pmax"] = u.get("pmin"), u.get("pmax")
        e = ev.get(m["machine_id"], {})
        m["rents"], m["price_changes"] = e.get("rents") or 0, e.get("price_changes") or 0
    return {"machines": ms, "snapshots": nsnap}


def machine_detail(mid, window):
    lo = since(window)
    with db.connect() as con:
        st = con.execute("SELECT * FROM mkt_state WHERE machine_id=?", (mid,)).fetchone()
        if not st:
            return None
        series = rows(con, "SELECT ts, num_gpus, rented, price_gpu, reliability FROM focus_obs"
                           " WHERE machine_id=? AND ts>=? ORDER BY ts", (mid, lo))
        evs = rows(con, "SELECT ts, kind, old, new, price_gpu FROM mkt_events WHERE machine_id=? AND ts>=?"
                        " ORDER BY ts DESC LIMIT 300", (mid, lo))
        mine = rows(con, "SELECT ts, listed, rented, num_gpus, price_gpu FROM my_obs WHERE machine_id=? AND ts>=?"
                         " ORDER BY ts", (mid, lo))
    return {"state": dict(st), "series": mine or series, "events": evs}


# ------------------------------------------------------------------ overview
@cached(30)
def overview():
    gpu = settings.get("focus_gpu")
    with db.connect() as con:
        last = con.execute("SELECT MAX(ts) FROM mkt_stats WHERE gpu_name=?", (gpu,)).fetchone()[0]
        cur = {r["segment"]: r for r in rows(con, "SELECT * FROM mkt_stats WHERE gpu_name=? AND ts=?", (gpu, last))} if last else {}
        ago = {}
        if last:
            t = (datetime.fromisoformat(last) - timedelta(hours=24)).isoformat()
            for seg in ("all", "v1"):
                r = _nearest(con, gpu, seg, t)
                ago[seg] = dict(r) if r else None
        totals = con.execute("""SELECT COUNT(*), SUM(num_gpus), SUM(rented), COUNT(DISTINCT gpu_name),
                                COUNT(DISTINCT host_id) FROM mkt_state WHERE online=1""").fetchone()
        ev24 = rows(con, """SELECT kind, COUNT(*) n FROM mkt_events WHERE gpu_name=? AND ts>=? GROUP BY kind""",
                    (gpu, since("24h")))
        runs = rows(con, "SELECT * FROM market_runs ORDER BY id DESC LIMIT 1")
        first = con.execute("SELECT MIN(ts) FROM market_runs WHERE ok=1").fetchone()[0]
        counts = con.execute("""SELECT (SELECT COUNT(*) FROM mkt_events), (SELECT COUNT(*) FROM focus_obs),
                                (SELECT COUNT(*) FROM mkt_stats), (SELECT COUNT(*) FROM market_runs WHERE ok=1)""").fetchone()
    return {"gpu": gpu, "ts": last, "current": cur, "day_ago": ago,
            "market_totals": {"machines": totals[0], "gpus": totals[1], "rented": totals[2], "models": totals[3],
                              "hosts": totals[4]},
            "events_24h": {r["kind"]: r["n"] for r in ev24}, "last_run": runs[0] if runs else None,
            "tracking_since": first,
            "rows": {"events": counts[0], "focus_obs": counts[1], "stats": counts[2], "runs": counts[3]}}
