"""Whole-market ingest: every machine on Vast.ai, every 5 minutes.

Source: 500.farm's public mirror of the Vast marketplace (/vastai-exporter/machines).
It lists every machine with an on-demand ask, rented or not, with `num_gpus_rented`,
so one gzip download (~4 MB) replaces thousands of rate-limited Vast API calls.
Cross-checked against direct Vast queries: rented/available state matched 48/50 of
the exact-tracked machines (the 2 mismatches were multi-GPU boxes mid-change)."""
import gzip
import json
import logging
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone

from . import config, db, settings

log = logging.getLogger("vast.market")
_cond = {"etag": None, "modified": None}
LAST = {"ok": None, "error": None, "source_ts": None, "ts": None, "machines": 0}
_slot = {"stats": None}      # non-focus GPU stats are written once per 15-minute slot


def now_iso():
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def record_failure(e):
    """Make an unexpected failure visible on the dashboard (Settings → health)."""
    ts = now_iso()
    LAST.update(ok=False, error=f"{type(e).__name__}: {e}"[:300], ts=ts)
    try:
        with db.connect() as con:
            con.execute("INSERT INTO market_runs(ts, ok, note) VALUES (?,?,?)", (ts, 0, LAST["error"]))
    except Exception:
        log.exception("could not record market failure")


def fetch():
    """Return (source_timestamp, [machine dicts]) or (None, None) if unchanged."""
    headers = {"Accept-Encoding": "gzip", "User-Agent": "vast-tracker/2.0 (single host dashboard)"}
    if _cond["etag"]:
        headers["If-None-Match"] = _cond["etag"]
    if _cond["modified"]:
        headers["If-Modified-Since"] = _cond["modified"]
    req = urllib.request.Request(config.FARM_URL, headers=headers)
    for attempt in range(4):
        try:
            with urllib.request.urlopen(req, timeout=120) as r:
                raw = r.read()
                if r.headers.get("Content-Encoding") == "gzip" or raw[:2] == b"\x1f\x8b":
                    raw = gzip.decompress(raw)
                _cond["etag"] = r.headers.get("ETag")
                _cond["modified"] = r.headers.get("Last-Modified")
            data = json.loads(raw)
            return data.get("timestamp"), data.get("offers") or []
        except urllib.error.HTTPError as e:
            if e.code == 304:
                return None, None
            if attempt == 3:
                raise
        except (urllib.error.URLError, TimeoutError, ValueError):
            if attempt == 3:
                raise
        time.sleep(5 * (attempt + 1))
    return None, None


def _f(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def normalize(x):
    n = x.get("num_gpus") or 1
    loc = x.get("location") or {}
    geo = x.get("geolocation") or ""
    country = loc.get("country") or (geo.rsplit(",", 1)[-1].strip() if "," in geo else geo[-2:] or None)
    return {
        "machine_id": x["machine_id"], "host_id": x.get("host_id"), "gpu_name": x.get("gpu_name"),
        "num_gpus": n, "rented": int(x.get("num_gpus_rented") or 0),
        "price_gpu": (x.get("dph_base") or 0) / n,
        "min_bid_gpu": (_f(x.get("min_bid")) or 0) / n if x.get("min_bid") else None,
        "storage_cost": _f(x.get("storage_cost")),
        "inet_up_cost": _f(x.get("inet_up_cost")), "inet_down_cost": _f(x.get("inet_down_cost")),
        "verified": 1 if x.get("verification") == "verified" else 0,
        "datacenter": 1 if x.get("hosting_type") == 1 else 0,
        "reliability": _f(x.get("reliability2") or x.get("reliability")),
        "geolocation": geo, "country": country, "lat": _f(loc.get("lat")), "lon": _f(loc.get("long")),
        "gpu_ram_gb": round((x.get("gpu_ram") or 0) / 1024, 1),
        "dlperf": _f(x.get("dlperf")), "tflops": _f(x.get("total_flops")),
        "cpu_name": x.get("cpu_name"), "cpu_cores": x.get("cpu_cores"),
        "cpu_ram_gb": round((x.get("cpu_ram") or 0) / 1024, 1),
        "disk_space_gb": _f(x.get("disk_space")), "disk_bw": _f(x.get("disk_bw")),
        "disk_name": x.get("disk_name"), "mobo_name": (x.get("mobo_name") or "").strip(),
        "pci_gen": _f(x.get("pci_gen")), "gpu_lanes": x.get("gpu_lanes"), "pcie_bw": _f(x.get("pcie_bw")),
        "inet_up": _f(x.get("inet_up")), "inet_down": _f(x.get("inet_down")),
        "ports": x.get("direct_port_count"), "static_ip": 1 if x.get("static_ip") else 0,
        "cuda_max": _f(x.get("cuda_max_good")), "driver_version": x.get("driver_version"),
        "min_chunk": x.get("min_chunk"), "end_date": _f(x.get("end_date")),
        "listed_since": _f(x.get("start_date")),
    }


STATE_COLS = list(normalize({"machine_id": 0}).keys())


def wpct(pairs, q):
    """GPU-weighted percentile. pairs = sorted [(price, weight)]."""
    if not pairs:
        return None
    total = sum(w for _, w in pairs)
    target, acc = q * total, 0
    for p, w in pairs:
        acc += w
        if acc >= target:
            return round(p, 5)
    return round(pairs[-1][0], 5)


def seg_stats(rows):
    allp = sorted((r["price_gpu"], r["num_gpus"]) for r in rows)
    rent = sorted((r["price_gpu"], r["rented"]) for r in rows if r["rented"])
    avail = sorted((r["price_gpu"], r["num_gpus"] - r["rented"]) for r in rows if r["num_gpus"] > r["rented"])
    gpus = sum(r["num_gpus"] for r in rows)
    rented = sum(r["rented"] for r in rows)
    return {
        "machines": len(rows), "gpus": gpus, "rented": rented,
        "util": round(rented / gpus, 4) if gpus else None,
        "p10": wpct(allp, .1), "p25": wpct(allp, .25), "p50": wpct(allp, .5),
        "p75": wpct(allp, .75), "p90": wpct(allp, .9),
        "r_p10": wpct(rent, .1), "r_p50": wpct(rent, .5), "r_p90": wpct(rent, .9),
        "a_p10": wpct(avail, .1), "a_p25": wpct(avail, .25), "a_p50": wpct(avail, .5),
        "a_min": round(avail[0][0], 5) if avail else None,
    }


def comparable(row, me):
    """Listings a renter would weigh against mine: same GPU, same verification, similar size."""
    return (row["gpu_name"] == me["gpu_name"] and row["verified"] == me["verified"]
            and (row["num_gpus"] <= 2) == (me["num_gpus"] <= 2))


# ---------------------------------------------------------------- de-noising
class Debouncer:
    """The mirror alternates between upstream views: about two-thirds of raw rented/price
    changes revert in the very next version (measured: 3,269 raw changes over 12 versions,
    1,923 of them immediate flip-backs). A change is only accepted once the same new value
    appears in 2 consecutive versions; machines appearing or vanishing are debounced the same way.
    Accepted events are stamped with the time the value first appeared."""
    CONFIRM = 2

    def __init__(self):
        self.lock = threading.Lock()
        self.confirmed = {}      # machine_id -> row (only for machines confirmed online)
        self.pending = {}        # machine_id -> (key, count, first_seen_ts, row)
        self.events = []         # accepted, not yet written
        self.latest = {}         # latest raw row per machine (spec fields)
        self.loaded = False
        self.bootstrapped = False
        self.versions = 0
        self.rejected = 0        # pending values that reverted (phantom changes filtered)
        self.last_source_ts = None
        self.last_version_at = None

    @staticmethod
    def key(r):
        return (r["rented"], round(r["price_gpu"], 4)) if r else None

    def load(self):
        """Seed confirmed state from the DB so restarts don't re-emit events."""
        cols = ", ".join(STATE_COLS)
        with db.connect() as con:
            rows = [dict(r) for r in con.execute(f"SELECT {cols} FROM mkt_state WHERE online=1")]
        self.confirmed = {r["machine_id"]: r for r in rows}
        self.bootstrapped = bool(rows)
        self.loaded = True

    def _ev(self, ts, r, kind, old, new):
        self.events.append((ts, r["machine_id"], r["gpu_name"], kind, old, new, r.get("price_gpu"), r.get("num_gpus")))

    def observe(self, rows, source_ts):
        ts = (source_ts or now_iso())[:19] + "+00:00"
        with self.lock:
            if not self.loaded:
                self.load()
            self.versions += 1
            self.last_source_ts, self.last_version_at = source_ts, now_iso()
            self.latest = rows
            if not self.bootstrapped:
                self.confirmed = dict(rows)
                self.bootstrapped = True
                return
            seen = set()
            for mid, r in rows.items():
                seen.add(mid)
                c = self.confirmed.get(mid)
                k = self.key(r)
                if c is not None and self.key(c) == k:
                    if mid in self.pending:
                        self.rejected += 1
                        del self.pending[mid]
                    self.confirmed[mid] = r          # refresh specs
                    continue
                p = self.pending.get(mid)
                if p and p[0] == k:
                    p = (k, p[1] + 1, p[2], r)
                else:
                    if p:
                        self.rejected += 1
                    p = (k, 1, ts, r)
                if p[1] >= self.CONFIRM:
                    self._accept(mid, c, r, p[2])
                    self.pending.pop(mid, None)
                else:
                    self.pending[mid] = p
            for mid in list(self.confirmed):
                if mid in seen:
                    continue
                p = self.pending.get(mid)
                if p and p[0] is None:
                    p = (None, p[1] + 1, p[2], None)
                else:
                    if p:
                        self.rejected += 1
                    p = (None, 1, ts, None)
                if p[1] >= self.CONFIRM:
                    c = self.confirmed.pop(mid)
                    self._ev(p[2], c, "vanish", c["rented"], None)
                    self.pending.pop(mid, None)
                else:
                    self.pending[mid] = p

    def _accept(self, mid, c, r, ts):
        if c is None:
            self._ev(ts, r, "appear", None, r["rented"])
        else:
            if r["rented"] != c["rented"]:
                self._ev(ts, r, "rent" if r["rented"] > c["rented"] else "release", c["rented"], r["rented"])
            if c["price_gpu"] and abs(r["price_gpu"] - c["price_gpu"]) / c["price_gpu"] > 0.005:
                self._ev(ts, r, "price", c["price_gpu"], r["price_gpu"])
        self.confirmed[mid] = r

    def take(self):
        with self.lock:
            ev, self.events = self.events, []
            return dict(self.confirmed), ev


TRACK = Debouncer()


def poll_once():
    """Fetch the mirror (cheap 304 when unchanged) and feed a new version to the debouncer."""
    source_ts, raw = fetch()
    if raw is None or (source_ts and source_ts == TRACK.last_source_ts):
        return False
    rows = {}
    for x in raw:
        if x.get("machine_id") is None or not x.get("num_gpus"):
            continue
        r = normalize(x)
        rows[r["machine_id"]] = r
    del raw
    TRACK.observe(rows, source_ts)
    LAST.update(poll_ok=True, poll_error=None, versions=TRACK.versions, rejected=TRACK.rejected,
                pending=len(TRACK.pending), last_version=source_ts)
    return True


def ingest():
    """Write the confirmed (de-noised) market state, events and stats to the DB."""
    t0 = time.time()
    ts = now_iso()
    if not TRACK.bootstrapped:
        try:
            poll_once()
        except Exception as e:
            LAST.update(ok=False, error=str(e)[:300], ts=ts)
            with db.connect() as con:
                con.execute("INSERT INTO market_runs(ts, ok, duration_s, note) VALUES (?,?,?,?)",
                            (ts, 0, round(time.time() - t0, 1), str(e)[:300]))
            log.error("market fetch failed: %s", e)
            return None
    if not TRACK.bootstrapped:
        return None
    if TRACK.last_version_at and (datetime.now(timezone.utc) - datetime.fromisoformat(TRACK.last_version_at)
                                  ).total_seconds() > 900:
        msg = f"no new market version since {TRACK.last_version_at}: {LAST.get('poll_error') or 'mirror stale'}"
        LAST.update(ok=False, error=msg, ts=ts)
        with db.connect() as con:
            con.execute("INSERT INTO market_runs(ts, ok, note) VALUES (?,?,?)", (ts, 0, msg[:300]))
        return None
    source_ts = TRACK.last_source_ts
    rows, events = TRACK.take()
    focus = settings.get("focus_gpu") or "RTX 4090"
    my = settings.my_ids()

    with db.connect() as con:
        prev = {r["machine_id"]: dict(r) for r in con.execute(
            "SELECT machine_id, gpu_name, num_gpus, rented, price_gpu, online FROM mkt_state")}
        bootstrap = not prev
        # 'appear' for a machine we knew before (offline) is really a 'return'
        events = [e if not (e[3] == "appear" and e[1] in prev) else (*e[:3], "return", *e[4:]) for e in events]

        # upsert state
        cols = STATE_COLS
        upd = ", ".join(f"{c}=excluded.{c}" for c in cols if c != "machine_id")
        con.executemany(
            f"INSERT INTO mkt_state({', '.join(cols)}, online, first_seen, last_seen, changed_at)"
            f" VALUES ({', '.join('?' * len(cols))}, 1, ?, ?, ?)"
            f" ON CONFLICT(machine_id) DO UPDATE SET {upd}, online=1, last_seen=excluded.last_seen",
            [tuple(r[c] for c in cols) + (ts, ts, ts) for r in rows.values()])
        gone = [mid for mid, p in prev.items() if p["online"] and mid not in rows]
        con.executemany("UPDATE mkt_state SET online=0, changed_at=? WHERE machine_id=?",
                        [(ts, m) for m in gone])
        changed = {e[1] for e in events}
        con.executemany("UPDATE mkt_state SET changed_at=? WHERE machine_id=?", [(ts, m) for m in changed])
        con.executemany("INSERT INTO mkt_events(ts, machine_id, gpu_name, kind, old, new, price_gpu, num_gpus)"
                        " VALUES (?,?,?,?,?,?,?,?)", events)

        # per-model stats
        by_gpu = {}
        for r in rows.values():
            by_gpu.setdefault(r["gpu_name"], []).append(r)
        ev_count = {}
        for e in events:
            k = (e[2], e[3])
            ev_count[k] = ev_count.get(k, 0) + 1
        stat_rows = []
        slot = int(time.time() // 900)
        all_models = slot != _slot["stats"]
        _slot["stats"] = slot
        for g, rs in by_gpu.items():
            if g != focus and not all_models:
                continue
            segs = {"all": rs, "verified": [r for r in rs if r["verified"]]}
            if g == focus:
                segs["v1"] = [r for r in rs if r["verified"] and r["num_gpus"] <= 2]
            for seg, srs in segs.items():
                if not srs:
                    continue
                s = seg_stats(srs)
                stat_rows.append((ts, g, seg, s["machines"], s["gpus"], s["rented"], s["util"],
                                  s["p10"], s["p25"], s["p50"], s["p75"], s["p90"],
                                  s["r_p10"], s["r_p50"], s["r_p90"], s["a_p10"], s["a_p25"], s["a_p50"],
                                  s["a_min"],
                                  ev_count.get((g, "rent"), 0) if seg == "all" else None,
                                  ev_count.get((g, "release"), 0) if seg == "all" else None,
                                  ev_count.get((g, "appear"), 0) + ev_count.get((g, "return"), 0) if seg == "all" else None,
                                  ev_count.get((g, "vanish"), 0) if seg == "all" else None))
        con.executemany("INSERT OR REPLACE INTO mkt_stats VALUES (" + ",".join("?" * 23) + ")", stat_rows)

        # per-machine focus observations every ~15 min
        last_focus = con.execute("SELECT MAX(ts) FROM focus_obs").fetchone()[0]
        if not last_focus or (datetime.fromisoformat(ts) - datetime.fromisoformat(last_focus)
                              ).total_seconds() >= config.FOCUS_OBS_EVERY_S - 60:
            con.executemany("INSERT OR REPLACE INTO focus_obs VALUES (?,?,?,?,?,?)",
                            [(ts, r["machine_id"], r["num_gpus"], r["rented"], r["price_gpu"], r["reliability"])
                             for r in by_gpu.get(focus, [])])

        # my machines
        for mid in my:
            me = rows.get(mid)
            if not me:
                con.execute("INSERT OR REPLACE INTO my_obs(ts, machine_id, listed) VALUES (?,?,0)", (ts, mid))
                continue
            comp = [r for r in by_gpu.get(me["gpu_name"], []) if comparable(r, me) and r["machine_id"] != mid]
            cheaper = sum(r["num_gpus"] - r["rented"] for r in comp
                          if r["price_gpu"] < me["price_gpu"] - 1e-9 and r["num_gpus"] > r["rented"])
            below = sum(r["num_gpus"] for r in comp if r["price_gpu"] < me["price_gpu"] - 1e-9)
            tot = sum(r["num_gpus"] for r in comp) or 1
            con.execute("INSERT OR REPLACE INTO my_obs VALUES (?,?,?,?,?,?,?,?,?)",
                        (ts, mid, 1, me["num_gpus"], me["rented"], me["price_gpu"], me["reliability"],
                         cheaper, round(below / tot, 4)))

        con.execute("INSERT INTO market_runs(ts, source_ts, ok, machines, events, duration_s) VALUES (?,?,?,?,?,?)",
                    (ts, source_ts, 1, len(rows), len(events), round(time.time() - t0, 1)))
    LAST.update(ok=True, error=None, source_ts=source_ts, ts=ts, machines=len(rows))
    LAST.update(versions=TRACK.versions, rejected=TRACK.rejected, pending=len(TRACK.pending))
    log.info("market: %d machines, %d confirmed events%s, %d phantom changes filtered so far (%.1fs)",
             len(rows), len(events), " (bootstrap)" if bootstrap else "", TRACK.rejected, time.time() - t0)
    return {"ts": ts, "machines": len(rows), "events": events, "bootstrap": bootstrap}


def prune():
    """Keep full resolution for RAW_RETENTION_DAYS, then thin to one row per hour."""
    cut = (datetime.now(timezone.utc) - timedelta(days=config.RAW_RETENTION_DAYS)).isoformat()
    with db.connect() as con:
        a = con.execute("DELETE FROM mkt_stats WHERE ts < ? AND substr(ts, 15, 2) NOT IN ('00','01','02','03','04')",
                        (cut,)).rowcount
        b = con.execute("DELETE FROM focus_obs WHERE ts < ? AND substr(ts, 15, 2) NOT IN"
                        " ('00','01','02','03','04','05','06','07','08','09','10','11','12','13','14')",
                        (cut,)).rowcount
        c = con.execute("DELETE FROM my_obs WHERE ts < ? AND substr(ts, 15, 2) NOT IN ('00','01','02','03','04')",
                        (cut,)).rowcount
        d = con.execute("DELETE FROM mkt_events WHERE ts < ? AND gpu_name != ?",
                        ((datetime.now(timezone.utc) - timedelta(days=90)).isoformat(),
                         settings.get("focus_gpu"))).rowcount
    if a or b or c or d:
        log.info("pruned %d stats, %d focus, %d my, %d events", a, b, c, d)
