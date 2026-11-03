"""Configuration. Every value can be overridden with an environment variable."""
import os
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent


def _env(name, default, cast=str):
    v = os.environ.get(name)
    return cast(v) if v not in (None, "") else default


DB_PATH = _env("VT_DB_PATH", str(BASE_DIR / "data" / "vast.db"))
API_BASE = _env("VT_API_BASE", "https://cloud.vast.ai/api/v0")
API_KEY = _env("VAST_API_KEY", "")          # optional; makes discovery exhaustive
HOST = _env("VT_HOST", "0.0.0.0")
PORT = _env("VT_PORT", 8787, int)
INTERVAL_S = _env("VT_INTERVAL_S", 900, int)            # 15 minutes
TARGET_MACHINES = _env("VT_TARGET_MACHINES", 50, int)
TIMEZONE = _env("VT_TZ", "America/New_York")
CALIBRATE_HOUR = _env("VT_CALIBRATE_HOUR", 0, int)      # local hour for daily re-pick
REQUEST_DELAY_S = _env("VT_REQUEST_DELAY_S", 0.8, float)

# Filters copied from the cloud.vast.ai URL the user supplied (exactly what the page sends,
# minus the $/hr cap, which is recalculated daily to hit TARGET_MACHINES).
BASE_FILTER = {
    "cpu_arch": {"in": ["amd64", "arm64"]},
    "gpu_name": {"in": [_env("VT_GPU_NAME", "RTX 4090")]},
    "gpu_mem_bw": {"lte": 8034.141162462954},
    "disk_space": {"gte": 16},
    "duration": {"gte": 604801.0804118213},          # >= 7 days max rental duration
    "verified": {"eq": True},
    "reliability2": {"gte": 0.9007387484403544},
    "inet_down_cost": {"lte": 0.09753068502171296},  # $99.87/TB
    "inet_up_cost": {"lte": 0.09753068502171296},
    "type": "ask",                                     # on-demand
    "resource_type": "gpu",
}
ALLOCATED_STORAGE_GB = 16   # same as page; dph_total includes this much disk

# ---------------------------------------------------------------- whole-market feed (v2)
# 500.farm mirrors the full Vast.ai marketplace (every listed machine, incl. rented ones,
# with num_gpus_rented) and refreshes about once a minute. Public, no key needed.
FARM_URL = _env("VT_FARM_URL", "https://500.farm/vastai-exporter/machines")
MARKET_INTERVAL_S = _env("VT_MARKET_INTERVAL_S", 300, int)      # 5 minutes (DB writes)
POLL_S = _env("VT_POLL_S", 45, int)                              # mirror poll; 304s are free
FOCUS_OBS_EVERY_S = _env("VT_FOCUS_OBS_EVERY_S", 900, int)      # per-machine 4090 rows
HOST_INTERVAL_S = _env("VT_HOST_INTERVAL_S", 900, int)          # account data (needs key)
RAW_RETENTION_DAYS = _env("VT_RAW_RETENTION_DAYS", 30, int)     # then thin to hourly
API_KEY_FILE = Path(DB_PATH).parent / "vast_api_key"
CONSOLE_BASE = _env("VT_CONSOLE_BASE", "https://console.vast.ai/api/v0")
AUTO_RELOAD = _env("VT_AUTO_RELOAD", 1, int)                    # restart on code change
LEGACY_TRACKER = _env("VT_LEGACY_TRACKER", 1, int)              # the original exact 50-machine tracker


def api_key():
    """Env var wins; otherwise data/vast_api_key (written from the Settings page)."""
    if API_KEY:
        return API_KEY
    try:
        return API_KEY_FILE.read_text().strip()
    except OSError:
        return ""
DISCOVERY_MAX_PRICE = _env("VT_DISCOVERY_MAX_PRICE", 1.20, float)
DISCOVERY_BAND = 0.04       # $/hr width of each discovery price band
DISCOVERY_PATIENCE = 4      # stop sampling a band after N calls with no new machines
DISCOVERY_MAX_CALLS_PER_BAND = 15
