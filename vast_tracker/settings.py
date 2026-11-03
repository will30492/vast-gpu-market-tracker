"""User settings stored in the DB, editable from the dashboard's Settings tab."""
import json

from . import db

DEFAULTS = {
    "my_machine_ids": "",          # comma-separated Vast machine ids (auto-filled from API key)
    "focus_gpu": "RTX 4090",
    "host_take": 0.75,             # host earns 75% of the renter-facing price (Vast adds 33.3%)
    "electricity_kwh": 0.30,       # $/kWh
    "watts_rented": 450,           # whole-system draw while a renter is using the GPU
    "watts_idle": 70,              # whole-system draw while idle
    "hardware_cost": 0,            # what you paid for the machine (for ROI / payback)
    "hardware_start": "",          # YYYY-MM-DD the machine started earning
    "monthly_fixed": 0,            # internet, insurance, etc. $/month
    "idle_alert_hours": 6,         # alert when my machine sits unrented this long
    "market_move_pct": 5,          # alert when 4090 median price moves this much in 24h
    "util_move_pts": 8,            # alert when 4090 utilisation moves this many points in 24h
    "webhook_url": "",             # ntfy.sh topic URL, Discord webhook, or any JSON endpoint
    "street_prices": {},           # {"RTX 5090": 2600, ...} for the expansion/ROI table
}
NUMERIC = {"host_take", "electricity_kwh", "watts_rented", "watts_idle", "hardware_cost",
           "monthly_fixed", "idle_alert_hours", "market_move_pct", "util_move_pts"}


def get_all():
    out = dict(DEFAULTS)
    with db.connect() as con:
        for k, v in con.execute("SELECT key, value FROM settings"):
            try:
                out[k] = json.loads(v)
            except ValueError:
                out[k] = v
    return out


def get(key):
    return get_all().get(key, DEFAULTS.get(key))


def update(values: dict):
    clean = {}
    for k, v in values.items():
        if k not in DEFAULTS:
            continue
        if k in NUMERIC:
            try:
                v = float(v) if v not in ("", None) else DEFAULTS[k]
            except (TypeError, ValueError):
                continue
        elif k == "street_prices":
            if isinstance(v, str):
                v = json.loads(v or "{}")
            v = {str(g): float(p) for g, p in v.items() if p not in ("", None)}
        elif k == "my_machine_ids":
            v = ",".join(str(int(x)) for x in str(v).replace(" ", ",").split(",") if x.strip())
        else:
            v = str(v).strip()
        clean[k] = v
    with db.connect() as con:
        con.executemany("INSERT INTO settings(key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE"
                        " SET value=excluded.value", [(k, json.dumps(v)) for k, v in clean.items()])
    return get_all()


def my_ids():
    raw = str(get("my_machine_ids") or "")
    return [int(x) for x in raw.split(",") if x.strip().isdigit()]
