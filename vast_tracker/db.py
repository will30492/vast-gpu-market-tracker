"""SQLite schema and helpers."""
import sqlite3
from pathlib import Path

from . import config

SCHEMA = """
CREATE TABLE IF NOT EXISTS machines (
    machine_id      INTEGER PRIMARY KEY,
    host_id         INTEGER,
    gpu_name        TEXT,
    gpus_total      INTEGER,
    gpu_ram_gb      REAL,
    gpu_mem_bw      REAL,
    tflops_per_gpu  REAL,
    dlperf_per_gpu  REAL,
    compute_cap     INTEGER,
    cuda_max        REAL,
    driver_version  TEXT,
    cpu_name        TEXT,
    cpu_cores       INTEGER,
    cpu_ram_gb      REAL,
    cpu_ghz         REAL,
    mobo_name       TEXT,
    pci_gen         REAL,
    gpu_lanes       INTEGER,
    pcie_bw         REAL,
    disk_name       TEXT,
    disk_bw         REAL,
    disk_space_gb   REAL,
    inet_up         REAL,
    inet_down       REAL,
    ports           INTEGER,
    geolocation     TEXT,
    verification    TEXT,
    datacenter      INTEGER,
    static_ip       INTEGER,
    max_duration_days REAL,
    first_seen      TEXT,
    last_seen       TEXT,
    updated_at      TEXT
);

CREATE TABLE IF NOT EXISTS runs (
    run_id      INTEGER PRIMARY KEY AUTOINCREMENT,
    ts          TEXT NOT NULL,
    kind        TEXT NOT NULL,          -- 'collect' | 'calibrate'
    ok          INTEGER NOT NULL,
    tracked     INTEGER,
    found       INTEGER,
    api_calls   INTEGER,
    duration_s  REAL,
    error       TEXT
);

-- one row per machine per collection run
CREATE TABLE IF NOT EXISTS snapshots (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id           INTEGER NOT NULL REFERENCES runs(run_id),
    machine_id       INTEGER NOT NULL REFERENCES machines(machine_id),
    ts               TEXT NOT NULL,
    listed           INTEGER NOT NULL,  -- 0 = machine absent from Vast (offline/delisted)
    available        INTEGER NOT NULL,  -- 1 = at least one GPU rentable right now
    gpus_total       INTEGER,
    gpus_available   INTEGER,
    utilization      REAL,              -- 1 - gpus_available/gpus_total (NULL if not listed)
    price_hr         REAL,              -- cheapest offer $/hr (what the page shows)
    price_per_gpu_hr REAL,
    price_full_hr    REAL,              -- whole-machine offer $/hr
    reliability      REAL,
    offers_json      TEXT,              -- [[num_gpus, dph_total, rentable], ...]
    UNIQUE(run_id, machine_id)
);
CREATE INDEX IF NOT EXISTS ix_snap_machine_ts ON snapshots(machine_id, ts);
CREATE INDEX IF NOT EXISTS ix_snap_ts ON snapshots(ts);

-- one row per daily price-cap recalculation
CREATE TABLE IF NOT EXISTS calibrations (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    ts           TEXT NOT NULL,
    price_cap    REAL,
    target       INTEGER,
    candidates   INTEGER,
    api_calls    INTEGER,
    machine_ids  TEXT
);

-- the current set of machines being recorded
CREATE TABLE IF NOT EXISTS tracked (
    machine_id      INTEGER PRIMARY KEY,
    calibration_id  INTEGER,
    rank            INTEGER,
    price_at_pick   REAL
);
"""

# ---------------------------------------------------------------- v2: whole market
SCHEMA_V2 = """
-- latest known state of EVERY machine on Vast (all GPU models)
CREATE TABLE IF NOT EXISTS mkt_state (
    machine_id    INTEGER PRIMARY KEY,
    host_id       INTEGER,
    gpu_name      TEXT,
    num_gpus      INTEGER,
    rented        INTEGER,          -- GPUs currently rented
    price_gpu     REAL,             -- renter-facing on-demand $/GPU/hr (dph_base / num_gpus)
    min_bid_gpu   REAL,
    storage_cost  REAL,             -- $/GB/month
    inet_up_cost  REAL, inet_down_cost REAL,   -- $/GB
    verified      INTEGER, datacenter INTEGER, reliability REAL,
    geolocation   TEXT, country TEXT, lat REAL, lon REAL,
    gpu_ram_gb    REAL, dlperf REAL, tflops REAL,
    cpu_name      TEXT, cpu_cores INTEGER, cpu_ram_gb REAL,
    disk_space_gb REAL, disk_bw REAL, disk_name TEXT, mobo_name TEXT,
    pci_gen REAL, gpu_lanes INTEGER, pcie_bw REAL,
    inet_up REAL, inet_down REAL, ports INTEGER, static_ip INTEGER,
    cuda_max REAL, driver_version TEXT, min_chunk INTEGER,
    end_date REAL, listed_since REAL,
    online        INTEGER NOT NULL DEFAULT 1,   -- 0 = vanished from the market
    first_seen    TEXT, last_seen TEXT, changed_at TEXT
);
CREATE INDEX IF NOT EXISTS ix_mkt_state_gpu ON mkt_state(gpu_name, online);

-- every change detected between two market snapshots
CREATE TABLE IF NOT EXISTS mkt_events (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    ts          TEXT NOT NULL,
    machine_id  INTEGER NOT NULL,
    gpu_name    TEXT,
    kind        TEXT NOT NULL,  -- rent | release | price | appear | vanish | return
    old         REAL, new REAL,
    price_gpu   REAL,           -- price at the time of the event
    num_gpus    INTEGER
);
CREATE INDEX IF NOT EXISTS ix_ev_gpu_ts ON mkt_events(gpu_name, ts);
CREATE INDEX IF NOT EXISTS ix_ev_m_ts ON mkt_events(machine_id, ts);

-- aggregate per GPU model per snapshot
CREATE TABLE IF NOT EXISTS mkt_stats (
    ts TEXT NOT NULL, gpu_name TEXT NOT NULL, segment TEXT NOT NULL,  -- all | verified | v1
    machines INTEGER, gpus INTEGER, rented INTEGER, util REAL,
    p10 REAL, p25 REAL, p50 REAL, p75 REAL, p90 REAL,
    r_p10 REAL, r_p50 REAL, r_p90 REAL,      -- rented GPUs
    a_p10 REAL, a_p25 REAL, a_p50 REAL,      -- available GPUs
    a_min REAL,
    rents INTEGER, releases INTEGER, appears INTEGER, vanishes INTEGER,
    PRIMARY KEY (gpu_name, segment, ts)
);
CREATE INDEX IF NOT EXISTS ix_stats_ts ON mkt_stats(ts);

-- per-machine observations for the focus GPU (default RTX 4090), every 15 min
CREATE TABLE IF NOT EXISTS focus_obs (
    ts TEXT NOT NULL, machine_id INTEGER NOT NULL,
    num_gpus INTEGER, rented INTEGER, price_gpu REAL, reliability REAL,
    PRIMARY KEY (machine_id, ts)
);
CREATE INDEX IF NOT EXISTS ix_focus_ts ON focus_obs(ts);

-- my machine(s), every market run
CREATE TABLE IF NOT EXISTS my_obs (
    ts TEXT NOT NULL, machine_id INTEGER NOT NULL,
    listed INTEGER, num_gpus INTEGER, rented INTEGER, price_gpu REAL, reliability REAL,
    cheaper_avail INTEGER,      -- comparable available GPUs priced below mine
    pct_rank REAL,              -- my price percentile among comparable listings (0=cheapest)
    PRIMARY KEY (machine_id, ts)
);

CREATE TABLE IF NOT EXISTS market_runs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts TEXT NOT NULL, source_ts TEXT, ok INTEGER, machines INTEGER, events INTEGER,
    duration_s REAL, note TEXT
);

CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT);

CREATE TABLE IF NOT EXISTS alerts (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts TEXT NOT NULL, level TEXT, kind TEXT, title TEXT, body TEXT,
    dedupe TEXT, sent INTEGER DEFAULT 0, seen INTEGER DEFAULT 0
);
CREATE INDEX IF NOT EXISTS ix_alerts_dedupe ON alerts(dedupe, ts);

-- account data (requires a Vast API key)
CREATE TABLE IF NOT EXISTS host_obs (
    ts TEXT NOT NULL, machine_id INTEGER NOT NULL,
    listed_gpu_cost REAL, gpu_occupancy TEXT, reliability REAL, num_reports INTEGER,
    raw TEXT, PRIMARY KEY (machine_id, ts)
);
CREATE TABLE IF NOT EXISTS earnings_daily (
    day TEXT NOT NULL, machine_id INTEGER NOT NULL,
    gpu_earn REAL, sto_earn REAL, bwu_earn REAL, bwd_earn REAL, total REAL, raw TEXT,
    PRIMARY KEY (day, machine_id)
);
CREATE TABLE IF NOT EXISTS account_obs (
    ts TEXT PRIMARY KEY, balance REAL, credit REAL, raw TEXT
);
CREATE TABLE IF NOT EXISTS official_history (
    ts INTEGER NOT NULL, gpu_name TEXT NOT NULL, data TEXT,
    PRIMARY KEY (gpu_name, ts)
);
"""


def connect():
    Path(config.DB_PATH).parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(config.DB_PATH, timeout=120)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA foreign_keys=ON")
    return con


def init():
    with connect() as con:
        con.executescript(SCHEMA)
        con.executescript(SCHEMA_V2)
        # one-time: drop history recorded before the de-noising filter existed (phantom events)
        if not con.execute("SELECT 1 FROM settings WHERE key='_denoise_reset'").fetchone():
            for t in ("mkt_events", "mkt_stats", "focus_obs", "my_obs", "market_runs", "alerts"):
                con.execute(f"DELETE FROM {t}")
            con.execute("INSERT INTO settings(key, value) VALUES ('_denoise_reset', '1')")
