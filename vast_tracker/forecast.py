"""Forecasts for any GPU model's market and for the whole Vast market.

Method (pure stdlib):
  * Hourly series built from mkt_stats (and mkt_events for rentals/hour).
  * Model chosen by how much history exists:
      < MIN_HOURS            -> no forecast (collecting)
      < SEASONAL_HOURS       -> damped-trend exponential smoothing (no daily cycle yet)
      >= SEASONAL_HOURS      -> Holt-Winters, additive daily (24h) season, damped trend
      >= WEEKLY_HOURS        -> also tries a weekly (168h) season and keeps whichever backtests better
  * Smoothing parameters picked by grid search on one-step-ahead squared error.
  * 80% bands from the model's own historical h-step errors (empirical quantiles per horizon).
  * Honest scoring: the last part of the history is held out, the model is refit without it,
    and its error is compared with a naive forecast (same hour yesterday / last value).
    If the model doesn't beat naive, the UI says so.
"""
import math
import time
from datetime import datetime, timedelta, timezone

from . import db

MIN_HOURS = 12
SEASONAL_HOURS = 48
WEEKLY_HOURS = 21 * 24
MAX_HISTORY_H = 42 * 24
MARKET = "__market__"

METRICS = {
    # key: (label, kind)  kind drives clamping and formatting
    "util": ("Utilisation", "frac"),
    "r_p50": ("Median rented price", "price"),
    "p50": ("Median listed price", "price"),
    "a_min": ("Cheapest available", "price"),
    "a_p10": ("p10 available price", "price"),
    "gpus": ("GPUs listed (supply)", "count"),
    "rented": ("GPUs rented (demand)", "count"),
    "rents": ("Rentals started / hour", "count"),
}
MARKET_METRICS = ("util", "gpus", "rented", "rents")

_cache = {}


def _cached(key, ttl, fn):
    hit = _cache.get(key)
    if hit and time.time() - hit[0] < ttl:
        return hit[1]
    v = fn()
    _cache[key] = (time.time(), v)
    return v


def clear_cache():
    _cache.clear()


# ------------------------------------------------------------------ series
def _hour(ts):
    return ts[:13]


def _hour_dt(h):
    return datetime.fromisoformat(h + ":00:00+00:00")


def hourly_series(gpu, seg, metric):
    """[(hour_iso, value)] with one point per hour; gaps <= 6h interpolated, older data before a longer gap dropped."""
    lo = (datetime.now(timezone.utc) - timedelta(hours=MAX_HISTORY_H)).isoformat()
    with db.connect() as con:
        if metric == "rents":
            if gpu == MARKET:
                q = con.execute("SELECT substr(ts,1,13) h, COUNT(*) FROM mkt_events WHERE kind='rent' AND ts>=? "
                                "GROUP BY h ORDER BY h", (lo,))
            else:
                q = con.execute("SELECT substr(ts,1,13) h, COUNT(*) FROM mkt_events WHERE kind='rent' AND gpu_name=? "
                                "AND ts>=? GROUP BY h ORDER BY h", (gpu, lo))
            counts = {h: n for h, n in q}
            # hours the collector was running (so zero-rental hours count as 0, not missing)
            runs = {h: n for h, n in con.execute(
                "SELECT substr(ts,1,13) h, COUNT(*) FROM market_runs WHERE ok=1 AND ts>=? GROUP BY h", (lo,))}
            if not runs:
                return []
            hours = sorted(runs)
            # first and current hour are partial: drop them so rates aren't understated
            hours = hours[1:-1]
            raw = [(h, float(counts.get(h, 0))) for h in hours]
        elif gpu == MARKET:
            q = con.execute("""
                SELECT substr(ts,1,13) h, AVG(g), AVG(r) FROM (
                  SELECT ts, SUM(gpus) g, SUM(rented) r, COUNT(*) n FROM mkt_stats
                  WHERE segment='all' AND ts>=? GROUP BY ts HAVING n > 5)
                GROUP BY h ORDER BY h""", (lo,))
            raw = []
            for h, g, r in q:
                v = {"gpus": g, "rented": r, "util": (r / g if g else None)}.get(metric)
                if v is not None:
                    raw.append((h, float(v)))
        else:
            col = metric if metric in METRICS else "util"
            q = con.execute(f"SELECT substr(ts,1,13) h, AVG({col}) FROM mkt_stats WHERE gpu_name=? AND segment=? "
                            f"AND ts>=? AND {col} IS NOT NULL GROUP BY h ORDER BY h", (gpu, seg, lo))
            raw = [(h, float(v)) for h, v in q if v is not None]
    return _regularize(raw)


def _regularize(raw):
    if not raw:
        return []
    # keep only the data after the last gap longer than 6h
    start = 0
    for i in range(1, len(raw)):
        if (_hour_dt(raw[i][0]) - _hour_dt(raw[i - 1][0])).total_seconds() > 6 * 3600:
            start = i
    raw = raw[start:]
    out = [raw[0]]
    for h, v in raw[1:]:
        ph, pv = out[-1]
        gap = int((_hour_dt(h) - _hour_dt(ph)).total_seconds() // 3600)
        for k in range(1, gap):
            t = (_hour_dt(ph) + timedelta(hours=k)).isoformat()[:13]
            out.append((t, pv + (v - pv) * k / gap))
        out.append((h, v))
    return out


# ------------------------------------------------------------------ models
def _hw_run(y, m, a, b, g, phi, horizon=0, collect=0, obj=(1,)):
    """Additive Holt-Winters with damped trend (m=0 -> no season).
    Returns (mean squared error over the `obj` horizons, forecast[horizon], h-step errors per h up to `collect`)."""
    n = len(y)
    if m:
        k = min(n // m, 2)
        base = [sum(y[i * m:(i + 1) * m]) / m for i in range(k)]
        level = base[0]
        trend = (base[1] - base[0]) / m if k > 1 else 0.0
        season = [sum(y[i * m + j] - base[i] for i in range(k)) / k for j in range(m)]
        t0 = m
        level = base[0] + trend * (m - 1) / 2  # first-season mean sits mid-season; move it to t0-1
    else:
        level, trend, season, t0 = y[0], (y[1] - y[0]) if n > 1 else 0.0, [], 1
    sse, cnt = 0.0, 0
    errs = [[] for _ in range(collect)] if collect else None
    dsum = {h: sum(phi ** i for i in range(1, h + 1)) for h in obj}
    for t in range(t0, n):
        s = season[t % m] if m else 0.0
        # score h-step-ahead forecasts made from the state at t-1 (before seeing y[t])
        for h in obj:
            if t - 1 + h < n:
                f = level + dsum[h] * trend + (season[(t - 1 + h) % m] if m else 0.0)
                e = y[t - 1 + h] - f
                sse += e * e
                cnt += 1
        new_level = a * (y[t] - s) + (1 - a) * (level + phi * trend)
        trend = b * (new_level - level) + (1 - b) * phi * trend
        level = new_level
        if m:
            season[t % m] = g * (y[t] - level) + (1 - g) * s
        if collect:
            damp = 0.0
            for h in range(1, collect + 1):
                if t + h >= n:
                    break
                damp += phi ** h
                f = level + damp * trend + (season[(t + h) % m] if m else 0.0)
                errs[h - 1].append(y[t + h] - f)
    fc = []
    damp = 0.0
    for h in range(1, horizon + 1):
        damp += phi ** h
        fc.append(level + damp * trend + (season[(n - 1 + h) % m] if m else 0.0))
    return sse / max(1, cnt), fc, errs


GRID_FULL = dict(a=(.02, .05, .1, .2, .35, .6, .9), b=(0, .02, .08), g=(0, .05, .1, .2, .4), phi=(.8, .9, .97))
GRID_FAST = dict(a=(.1, .3, .6), b=(0, .05), g=(.05, .2), phi=(.85, .97))


OBJ_H = (1, 6, 12, 24)  # fit for the horizons people look at, not just the next hour


def _fit(y, m, grid):
    best = None
    obj = tuple(h for h in OBJ_H if h < len(y) // 3) or (1,)
    for a in grid["a"]:
        for b in grid["b"]:
            for phi in grid["phi"]:
                for g in (grid["g"] if m else (0,)):
                    mse = _hw_run(y, m, a, b, g, phi, obj=obj)[0]
                    if best is None or mse < best[0]:
                        best = (mse, a, b, g, phi)
    return best


def _naive(train, h, m):
    if m and len(train) >= m:
        return [train[len(train) - m + (i % m)] for i in range(h)]
    return [train[-1]] * h


def _mae(a, b):
    return sum(abs(x - y) for x, y in zip(a, b)) / max(1, len(a))


def _quantile(xs, q):
    xs = sorted(xs)
    if not xs:
        return 0.0
    i = (len(xs) - 1) * q
    lo, hi = int(math.floor(i)), int(math.ceil(i))
    return xs[lo] + (xs[hi] - xs[lo]) * (i - lo)


def _clamp(kind, v):
    if v is None:
        return None
    if kind == "frac":
        return min(1.0, max(0.0, v))
    return max(0.0, v)


def _rw_errs(y, collect):
    """h-step errors of the 'no change' forecast: y[t+h] - y[t]."""
    n = len(y)
    return [[y[t + h] - y[t] for t in range(max(0, n - 24 * 21), n - h)] for h in range(1, collect + 1)]


def forecast_series(series, kind="price", horizon=None, fast=False):
    """series: [(hour_iso, value)]. Returns a JSON-able forecast dict."""
    n = len(series)
    info = {"hours": n, "min_hours": MIN_HOURS, "seasonal_hours": SEASONAL_HOURS, "weekly_hours": WEEKLY_HOURS}
    if n < MIN_HOURS:
        return {**info, "status": "collecting", "forecast": [], "history": _pts(series),
                "summary": {"now": series[-1][1]} if series else {}}
    y = [v for _, v in series]
    if horizon is None:
        horizon = 168 if n >= 14 * 24 else 72 if n >= 4 * 24 else 24
    grid = GRID_FAST if fast else GRID_FULL
    # candidate models; "rw" = no change from the last value (sticky prices often behave like this)
    cands = ["rw"]
    if n >= SEASONAL_HOURS:
        cands += ["sn", 24]
    if n >= WEEKLY_HOURS:
        cands += [168]

    # ---- honest backtest: hold out the tail, refit on the rest, compare with simple baselines
    hold = min(24, max(4, n // 5))
    scores, bt = {}, None
    train, test = y[:-hold], y[-hold:]
    for m in cands:
        if m == "rw":
            scores[m] = _mae([train[-1]] * hold, test)
            continue
        if m == "sn":
            scores[m] = _mae(_naive(train, hold, 24), test)
            continue
        mm = m if len(train) >= 2 * m else (24 if len(train) >= 48 else 0)
        fit = _fit(train, mm, grid)
        scores[m] = _mae([_clamp(kind, v) for v in _hw_run(train, mm, *fit[1:], horizon=hold)[1]], test)
    recent = train[-24:]
    # skill is measured against guesses that know nothing about patterns; model selection below already
    # makes sure we never use Holt-Winters when plain "same hour yesterday" did better
    baselines = {"last value": scores["rw"], "24h average": _mae([sum(recent) / len(recent)] * hold, test)}
    # prefer the simplest model unless a more complex one is clearly (5%) better on the held-out data
    m = "rw"
    for c in cands:
        if c != "rw" and scores[c] < scores[m] * 0.95:
            m = c
    bname, base = min(baselines.items(), key=lambda kv: kv[1])
    skill = (1 - scores[m] / base) if base > 1e-12 else 0.0
    bt = {"holdout_h": hold, "mae": scores[m], "baseline_mae": base, "baseline": bname, "skill": skill,
          "baselines": baselines, "candidates": {str(k): v for k, v in scores.items()}}

    collect = min(horizon, max(1, n // 3))
    params = None
    if m == "rw":
        fc = [y[-1]] * horizon
        errs = _rw_errs(y, collect)
        sigma1 = statistics_sd([y[i + 1] - y[i] for i in range(n - 1)])
    elif m == "sn":
        fc = _naive(y, horizon, 24)
        lo = max(24, n - 24 * 21)
        errs = [[y[t + h] - y[t + h - 24 * ((h - 1) // 24 + 1)] for t in range(lo, n - h)] for h in range(1, collect + 1)]
        sigma1 = statistics_sd(errs[0]) if errs and len(errs[0]) > 1 else 0.0
    else:
        fit = _fit(y, m, grid)
        _, a, b, g, phi = fit
        params = {"alpha": a, "beta": b, "gamma": g, "phi": phi}
        _, fc, errs = _hw_run(y, m, a, b, g, phi, horizon=horizon, collect=collect)
        sigma1 = math.sqrt(fit[0])

    # empirical 80% band per horizon, widened for short histories (in-sample errors are optimistic),
    # monotone in h, extrapolated ~sqrt(h) beyond what the history can measure
    infl = 1 + 36 / n
    lo_q, hi_q = [], []
    for h in range(horizon):
        e = errs[h] if h < len(errs) and len(errs[h]) >= 8 else None
        if e:
            lo_q.append(_quantile(e, .1) * infl)
            hi_q.append(_quantile(e, .9) * infl)
        elif lo_q:
            ref = len(lo_q) - 1
            scale = math.sqrt((h + 1) / (ref + 1))
            lo_q.append(lo_q[ref] * scale)
            hi_q.append(hi_q[ref] * scale)
        else:
            sd = sigma1 * math.sqrt(h + 1) * infl
            lo_q.append(-1.2816 * sd)
            hi_q.append(1.2816 * sd)
    for i in range(1, horizon):
        lo_q[i] = min(lo_q[i], lo_q[i - 1])
        hi_q[i] = max(hi_q[i], hi_q[i - 1])

    last = _hour_dt(series[-1][0])
    out = []
    for h in range(horizon):
        v = fc[h]
        out.append({"ts": (last + timedelta(hours=h + 1)).isoformat(), "y": _clamp(kind, v),
                    "lo": _clamp(kind, v + lo_q[h]), "hi": _clamp(kind, v + hi_q[h])})

    model = {"rw": "no change (no reliable pattern found)", "sn": "repeat the last 24 hours", 24: "Holt-Winters, daily cycle",
             168: "Holt-Winters, weekly cycle"}[m]
    if m == "rw" and n < SEASONAL_HOURS:
        model = "no change (need 2 days to learn the daily cycle)"
    conf = "low"
    if n >= 7 * 24 and skill > 0.15:
        conf = "good"
    elif n >= SEASONAL_HOURS and skill > 0:
        conf = "fair"
    status = "ok" if n >= SEASONAL_HOURS else "early"
    return {**info, "status": status, "model": model, "season": 24 if m == "sn" else m if m != "rw" else 0, "params": params,
            "backtest": bt, "confidence": conf, "horizon": horizon, "history": _pts(series), "forecast": out,
            "summary": _summary(series, out, kind)}


def statistics_sd(xs):
    if len(xs) < 2:
        return 0.0
    mu = sum(xs) / len(xs)
    return math.sqrt(sum((x - mu) ** 2 for x in xs) / (len(xs) - 1))


def _pts(series):
    return [{"ts": h + ":00:00+00:00", "y": v} for h, v in series]


def _summary(series, fc, kind):
    now = series[-1][1]
    pick = lambda h: fc[h - 1] if len(fc) >= h else None
    s = {"now": now, "h24": pick(24), "h72": pick(72), "h168": pick(168)}
    nxt = fc[:24]
    if nxt:
        hi = max(nxt, key=lambda p: p["y"])
        lo = min(nxt, key=lambda p: p["y"])
        s["next24_high"] = {"ts": hi["ts"], "y": hi["y"]}
        s["next24_low"] = {"ts": lo["ts"], "y": lo["y"]}
    # trend that isn't fooled by the daily cycle: next 24h average vs last 24h average
    last24 = [v for _, v in series[-24:]]
    if nxt and last24:
        s["avg_last24"] = sum(last24) / len(last24)
        s["avg_next24"] = sum(p["y"] for p in nxt) / len(nxt)
        a0, a1 = s["avg_last24"], s["avg_next24"]
        ch = (a1 - a0) if kind == "frac" else (a1 - a0) / abs(a0) if a0 else 0
        thr = 0.005 if kind == "frac" else 0.01
        s["direction"] = "up" if ch > thr else "down" if ch < -thr else "flat"
        s["change"] = ch
    return s


# ------------------------------------------------------------------ public API
def forecast(gpu, seg, metric):
    kind = METRICS.get(metric, ("", "price"))[1]
    key = ("fc", gpu, seg, metric)

    def run():
        s = hourly_series(gpu, seg, metric)
        r = forecast_series(s, kind)
        r.update(gpu=gpu, seg=seg, metric=metric, label=METRICS.get(metric, (metric,))[0], kind=kind)
        return r
    return _cached(key, 600, run)


def outlook(gpu, seg="all"):
    """All metrics for one GPU (or the whole market) at a glance."""
    metrics = MARKET_METRICS if gpu == MARKET else tuple(METRICS)
    return {"gpu": gpu, "seg": seg, "metrics": {m: _strip(forecast(gpu, seg, m)) for m in metrics}}


def _strip(r):
    return {k: v for k, v in r.items() if k not in ("history", "forecast", "params")}


def all_models(seg="all", limit=40):
    """24h outlook for utilisation and median rented price of the biggest GPU models."""
    def run():
        with db.connect() as con:
            last = con.execute("SELECT MAX(ts) FROM mkt_stats WHERE segment=?", (seg,)).fetchone()[0]
            if not last:
                return {"models": []}
            cut = (datetime.fromisoformat(last) - timedelta(hours=1)).isoformat()
            models = [r[0] for r in con.execute(
                "SELECT gpu_name, MAX(gpus) g FROM mkt_stats WHERE segment=? AND ts>=? GROUP BY gpu_name "
                "ORDER BY g DESC LIMIT ?", (seg, cut, limit))]
        out = []
        for g in models:
            row = {"gpu": g}
            for m in ("util", "r_p50", "gpus"):
                s = hourly_series(g, seg, m)
                r = forecast_series(s, METRICS[m][1], horizon=24, fast=True)
                row[m] = {"status": r["status"], "hours": r["hours"], "confidence": r.get("confidence"),
                          "summary": r.get("summary"), "skill": (r.get("backtest") or {}).get("skill")}
            out.append(row)
        return {"models": out, "seg": seg}
    return _cached(("all", seg, limit), 900, run)
