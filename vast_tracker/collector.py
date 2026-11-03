"""Discovery (daily price-cap calibration) and the 15-minute collection run."""
import json
import logging
import time
from datetime import datetime, timezone

from . import api, config, db

log = logging.getLogger("vast.collector")


def now_iso():
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


# ---------------------------------------------------------------- discovery
def discover_candidates():
    """Find machines matching the page filters, cheapest first.

    Without an API key Vast returns a *random sample* of matching offers on every
    call, so each price band is re-queried until several calls in a row reveal no new
    machines. Returns {machine_id: cheapest dph_total}."""
    best = {}

    def sample_band(lo, hi):
        """Re-query one price band until it stops yielding new machines; split the
        band in half if it is too crowded to saturate."""
        q = dict(config.BASE_FILTER, dph_total={"gte": lo, "lt": hi})
        stale, calls = 0, 0
        while stale < config.DISCOVERY_PATIENCE:
            if calls >= config.DISCOVERY_MAX_CALLS_PER_BAND:
                if hi - lo > 0.004:
                    mid = round((lo + hi) / 2, 5)
                    return calls + sample_band(lo, mid) + sample_band(mid, hi)
                break
            offers = api.search(q)
            calls += 1
            new = 0
            for o in offers:
                m, p = o["machine_id"], o["dph_total"]
                if m not in best:
                    new += 1
                if m not in best or p < best[m]:
                    best[m] = p
            if not offers or (config.api_key() and len(offers) < 64):
                break  # empty, or authenticated results (complete)
            stale = 0 if new else stale + 1
        return calls

    lo = 0.0
    while lo < config.DISCOVERY_MAX_PRICE:
        hi = round(lo + config.DISCOVERY_BAND, 4)
        calls = sample_band(lo, hi)
        below = sum(1 for p in best.values() if p < hi)
        log.info("band $%.2f-%.2f: %d calls, %d machines priced below $%.2f",
                 lo, hi, calls, below, hi)
        # one extra band past the target gives a safety margin for sampling misses
        if below >= config.TARGET_MACHINES and lo > 0 and \
                sum(1 for p in best.values() if p < lo) >= config.TARGET_MACHINES:
            break
        lo = hi
    return best


def calibrate():
    """Daily: choose the TARGET_MACHINES cheapest machines and set the price cap."""
    t0, c0 = time.time(), api.CALLS
    ts = now_iso()
    with db.connect() as con:
        try:
            best = discover_candidates()
            ranked = sorted(best.items(), key=lambda kv: (kv[1], kv[0]))
            chosen = ranked[: config.TARGET_MACHINES]
            if not chosen:
                raise RuntimeError("discovery returned no machines")
            cap = chosen[-1][1]
            ids = [m for m, _ in chosen]
            cur = con.execute(
                "INSERT INTO calibrations(ts, price_cap, target, candidates, api_calls, machine_ids)"
                " VALUES (?,?,?,?,?,?)",
                (ts, cap, config.TARGET_MACHINES, len(best), api.CALLS - c0, json.dumps(ids)))
            cal_id = cur.lastrowid
            con.execute("DELETE FROM tracked")
            con.executemany(
                "INSERT INTO tracked(machine_id, calibration_id, rank, price_at_pick) VALUES (?,?,?,?)",
                [(m, cal_id, i + 1, p) for i, (m, p) in enumerate(chosen)])
            con.execute(
                "INSERT INTO runs(ts, kind, ok, tracked, found, api_calls, duration_s) VALUES (?,?,?,?,?,?,?)",
                (ts, "calibrate", 1, len(ids), len(best), api.CALLS - c0, round(time.time() - t0, 1)))
            log.info("calibrated: cap $%.4f/hr, %d tracked of %d candidates (%d API calls)",
                     cap, len(ids), len(best), api.CALLS - c0)
            return cap, ids
        except Exception as e:
            con.execute(
                "INSERT INTO runs(ts, kind, ok, api_calls, duration_s, error) VALUES (?,?,?,?,?,?)",
                (ts, "calibrate", 0, api.CALLS - c0, round(time.time() - t0, 1), str(e)[:500]))
            con.commit()
            log.exception("calibration failed")
            raise


# ---------------------------------------------------------------- collection
def _num(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def machine_spec(offers):
    """Spec row from the offer that covers the most GPUs (= whole machine)."""
    o = max(offers, key=lambda x: (x.get("num_gpus") or 0))
    n = o.get("num_gpus") or 1
    return {
        "host_id": o.get("host_id"),
        "gpu_name": o.get("gpu_name"),
        "gpus_total": gpus_total(offers),
        "gpu_ram_gb": round((o.get("gpu_ram") or 0) / 1024, 1),
        "gpu_mem_bw": o.get("gpu_mem_bw"),
        "tflops_per_gpu": round((o.get("total_flops") or 0) / n, 1),
        "dlperf_per_gpu": round((o.get("dlperf") or 0) / n, 1),
        "compute_cap": o.get("compute_cap"),
        "cuda_max": _num(o.get("cuda_max_good")),
        "driver_version": o.get("driver_version"),
        "cpu_name": o.get("cpu_name"),
        "cpu_cores": o.get("cpu_cores"),
        "cpu_ram_gb": round((o.get("cpu_ram") or 0) / 1024, 1),
        "cpu_ghz": o.get("cpu_ghz"),
        "mobo_name": o.get("mobo_name"),
        "pci_gen": o.get("pci_gen"),
        "gpu_lanes": o.get("gpu_lanes"),
        "pcie_bw": o.get("pcie_bw"),
        "disk_name": o.get("disk_name"),
        "disk_bw": o.get("disk_bw"),
        "disk_space_gb": round(o.get("disk_space") or 0, 1),
        "inet_up": o.get("inet_up"),
        "inet_down": o.get("inet_down"),
        "ports": o.get("direct_port_count"),
        "geolocation": o.get("geolocation"),
        "verification": o.get("verification"),
        "datacenter": 1 if o.get("hosting_type") == 1 else 0,
        "static_ip": 1 if o.get("static_ip") else 0,
        "max_duration_days": round((o.get("duration") or 0) / 86400, 1),
    }


def gpus_total(offers):
    tot = 0
    for o in offers:
        n, f = o.get("num_gpus") or 0, o.get("gpu_frac") or 0
        tot = max(tot, round(n / f) if f else n)
    return tot or None


def summarize(offers):
    total = gpus_total(offers) or 1
    avail_gpus = max([o["num_gpus"] for o in offers if o.get("_available")] or [0])
    full = [o["dph_total"] for o in offers if o.get("num_gpus") == total]
    return {
        "available": 1 if avail_gpus > 0 else 0,
        "gpus_total": total,
        "gpus_available": avail_gpus,
        "utilization": round(1 - avail_gpus / total, 4),
        "price_hr": min(o["dph_total"] for o in offers),
        "price_per_gpu_hr": min(o["dph_total"] / max(o["num_gpus"], 1) for o in offers),
        "price_full_hr": min(full) if full else None,
        "reliability": max(o.get("reliability2") or 0 for o in offers),
        "offers_json": json.dumps(sorted(
            [[o["num_gpus"], round(o["dph_total"], 4), 1 if o.get("_available") else 0] for o in offers])),
    }


def collect():
    """Record price + availability for every tracked machine."""
    t0, c0 = time.time(), api.CALLS
    ts = now_iso()
    with db.connect() as con:
        ids = [r[0] for r in con.execute("SELECT machine_id FROM tracked ORDER BY rank")]
        if not ids:
            raise RuntimeError("no tracked machines; run calibrate first")
        run_id = con.execute("INSERT INTO runs(ts, kind, ok) VALUES (?,?,0)", (ts, "collect")).lastrowid
        con.commit()    # don't hold the SQLite write lock during ~100 s of API calls
        try:
            offers = api.offers_for_machines(ids)
            by_m = {}
            for o in offers:
                if not o.get("is_bid"):
                    by_m.setdefault(o["machine_id"], []).append(o)
            for m in ids:
                offs = by_m.get(m)
                if offs:
                    spec = machine_spec(offs)
                    cols = ", ".join(spec)
                    ph = ", ".join("?" * len(spec))
                    upd = ", ".join(f"{k}=excluded.{k}" for k in spec)
                    con.execute(
                        f"INSERT INTO machines(machine_id, {cols}, first_seen, last_seen, updated_at)"
                        f" VALUES (?, {ph}, ?, ?, ?) ON CONFLICT(machine_id) DO UPDATE SET {upd},"
                        f" last_seen=excluded.last_seen, updated_at=excluded.updated_at",
                        (m, *spec.values(), ts, ts, ts))
                    s = summarize(offs)
                    con.execute(
                        "INSERT INTO snapshots(run_id, machine_id, ts, listed, available, gpus_total,"
                        " gpus_available, utilization, price_hr, price_per_gpu_hr, price_full_hr,"
                        " reliability, offers_json) VALUES (?,?,?,1,?,?,?,?,?,?,?,?,?)",
                        (run_id, m, ts, s["available"], s["gpus_total"], s["gpus_available"],
                         s["utilization"], s["price_hr"], s["price_per_gpu_hr"], s["price_full_hr"],
                         s["reliability"], s["offers_json"]))
                else:
                    # machine vanished from Vast: offline or delisted by host
                    con.execute("INSERT OR IGNORE INTO machines(machine_id, first_seen, updated_at)"
                                " VALUES (?,?,?)", (m, ts, ts))
                    con.execute(
                        "INSERT INTO snapshots(run_id, machine_id, ts, listed, available) VALUES (?,?,?,0,0)",
                        (run_id, m, ts))
            con.execute("UPDATE runs SET ok=1, tracked=?, found=?, api_calls=?, duration_s=? WHERE run_id=?",
                        (len(ids), len(by_m), api.CALLS - c0, round(time.time() - t0, 1), run_id))
            log.info("collected %d/%d tracked machines (%d offers, %d API calls)",
                     len(by_m), len(ids), len(offers), api.CALLS - c0)
            return len(by_m), len(ids)
        except Exception as e:
            con.rollback()
            con.execute("UPDATE runs SET ok=0, tracked=?, api_calls=?, duration_s=?, error=? WHERE run_id=?",
                        (len(ids), api.CALLS - c0, round(time.time() - t0, 1), str(e)[:500], run_id))
            con.commit()
            log.exception("collection failed")
            raise
