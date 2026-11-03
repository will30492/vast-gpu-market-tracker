#!/usr/bin/env python3
"""Vast.ai machine tracker.

  python main.py run         # scheduler (every 15 min + daily re-pick) + dashboard
  python main.py calibrate   # pick the 50 cheapest machines now
  python main.py collect     # one collection run now
  python main.py serve       # dashboard only
  python main.py market      # one whole-market ingest now (v2)
"""
import logging
import os
import py_compile
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from pathlib import Path

from vast_tracker import alerts, analysis, collector, config, db, hostapi, market, server

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
try:   # also log to data/tracker.log (rotating) so problems are visible without `docker logs`
    from logging.handlers import RotatingFileHandler
    Path(config.DB_PATH).parent.mkdir(parents=True, exist_ok=True)
    _fh = RotatingFileHandler(Path(config.DB_PATH).parent / "tracker.log", maxBytes=5_000_000, backupCount=2)
    _fh.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s"))
    logging.getLogger().addHandler(_fh)
except OSError:
    pass
log = logging.getLogger("vast.main")
TZ = ZoneInfo(config.TIMEZONE)


def calibration_due(con):
    row = con.execute("SELECT ts FROM calibrations ORDER BY id DESC LIMIT 1").fetchone()
    if not row:
        return True
    last = datetime.fromisoformat(row[0]).astimezone(TZ)
    now = datetime.now(TZ)
    today_mark = now.replace(hour=config.CALIBRATE_HOUR, minute=0, second=0, microsecond=0)
    if now < today_mark:
        today_mark -= timedelta(days=1)
    return last < today_mark


def next_calibration():
    now = datetime.now(TZ)
    mark = now.replace(hour=config.CALIBRATE_HOUR, minute=0, second=0, microsecond=0)
    if mark <= now:
        mark += timedelta(days=1)
    return mark.astimezone(timezone.utc).isoformat()


def tick():
    with db.connect() as con:
        due = calibration_due(con)
    if due:
        try:
            collector.calibrate()
        except Exception:
            log.error("calibration failed; keeping previous machine set")
    try:
        collector.collect()
    except Exception:
        log.error("collection failed; will retry next interval")


def scheduler():
    iv = config.INTERVAL_S
    with db.connect() as con:
        last = con.execute("SELECT ts FROM runs WHERE kind='collect' AND ok=1"
                           " ORDER BY run_id DESC LIMIT 1").fetchone()
    stale = (not last) or (datetime.now(timezone.utc) -
                           datetime.fromisoformat(last[0])).total_seconds() > iv * 0.8
    with db.connect() as con:
        due = calibration_due(con)
    if stale or due:          # catch up immediately after a restart
        tick()
    while True:
        nxt = (int(time.time()) // iv + 1) * iv          # aligned to :00 :15 :30 :45
        server.STATE["next_run"] = datetime.fromtimestamp(nxt, timezone.utc).isoformat()
        server.STATE["next_calibration"] = next_calibration()
        time.sleep(max(1, nxt - time.time()))
        tick()


def market_loop():
    """Whole-market ingest every MARKET_INTERVAL_S (aligned), alerts, daily pruning."""
    iv = config.MARKET_INTERVAL_S
    last_prune = 0
    while True:
        retry = False
        try:
            res = market.ingest()
            analysis.clear_cache()
            alerts.evaluate(res)
            retry = market.LAST.get("ok") is False
        except Exception as e:
            log.exception("market run failed")
            market.record_failure(e)
            retry = True
        if time.time() - last_prune > 86400:
            try:
                market.prune()
            except Exception:
                log.exception("prune failed")
            last_prune = time.time()
        nxt = (int(time.time()) // iv + 1) * iv + 20      # +20s: let the mirror refresh first
        if retry:
            nxt = min(nxt, time.time() + 60)              # failed: try again in a minute
        server.STATE["next_market"] = datetime.fromtimestamp(nxt, timezone.utc).isoformat()
        time.sleep(max(1, nxt - time.time()))


def poll_loop():
    """Fetch every new mirror version (~1/min) so the debouncer sees consecutive versions."""
    while True:
        try:
            market.poll_once()
        except Exception as e:
            market.LAST.update(poll_ok=False, poll_error=f"{type(e).__name__}: {e}"[:300])
            log.warning("mirror poll failed: %s", e)
        time.sleep(config.POLL_S)


def host_loop():
    """Account data from the Vast API when a key is configured (checked every interval)."""
    backfilled = False
    while True:
        if config.api_key():
            try:
                hostapi.collect()
                if not backfilled:
                    n = hostapi.backfill_history()
                    log.info("official history backfill: %d points", n)
                    backfilled = True
            except Exception:
                log.exception("host api run failed")
        time.sleep(config.HOST_INTERVAL_S)


def code_mtime():
    root = Path(__file__).resolve().parent
    files = [root / "main.py", *sorted((root / "vast_tracker").glob("*.py"))]
    return files, max(f.stat().st_mtime for f in files)


def reloader():
    """Restart the process when the code changes (after it compiles), so upgrades
    dropped into the mounted folder go live without touching Docker."""
    _, base = code_mtime()
    while True:
        time.sleep(10)
        try:
            files, m = code_mtime()
            if m <= base:
                continue
            time.sleep(5)                     # let a multi-file edit finish
            files, m = code_mtime()
            for f in files:
                py_compile.compile(str(f), doraise=True)
            log.warning("code changed; restarting")
            os.execv(sys.executable, [sys.executable, "-u", *sys.argv])
        except py_compile.PyCompileError as e:
            log.error("code changed but does not compile; not restarting: %s", e)
            base = m
        except Exception:
            log.exception("reloader error")


def main():
    cmd = sys.argv[1] if len(sys.argv) > 1 else "run"
    db.init()
    if cmd == "calibrate":
        collector.calibrate()
    elif cmd == "collect":
        collector.collect()
    elif cmd == "serve":
        server.serve()
    elif cmd == "market":
        res = market.ingest()
        alerts.evaluate(res)
    elif cmd == "run":
        if config.LEGACY_TRACKER:
            threading.Thread(target=scheduler, daemon=True, name="scheduler").start()
        threading.Thread(target=poll_loop, daemon=True, name="poll").start()
        threading.Thread(target=market_loop, daemon=True, name="market").start()
        threading.Thread(target=host_loop, daemon=True, name="host").start()
        if config.AUTO_RELOAD:
            threading.Thread(target=reloader, daemon=True, name="reloader").start()
        server.serve()
    else:
        print(__doc__)
        sys.exit(2)


if __name__ == "__main__":
    main()
