"""Tiny Vast.ai search client (stdlib only)."""
import json
import logging
import time
import urllib.error
import urllib.parse
import urllib.request

from . import config

log = logging.getLogger("vast.api")
_last_call = 0.0
CALLS = 0


def search(query: dict, retries: int = 5) -> list:
    """GET /bundles/?q=... and return the offers list."""
    global _last_call, CALLS
    q = dict(query)
    q.setdefault("limit", 64)
    q.setdefault("allocated_storage", config.ALLOCATED_STORAGE_GB)
    url = f"{config.API_BASE}/bundles/?" + urllib.parse.urlencode({"q": json.dumps(q)})
    headers = {"Accept": "application/json", "User-Agent": "vast-tracker/1.0"}
    key = config.api_key()
    if key:
        headers["Authorization"] = f"Bearer {key}"
    for attempt in range(retries):
        wait = config.REQUEST_DELAY_S - (time.time() - _last_call)
        if wait > 0:
            time.sleep(wait)
        _last_call = time.time()
        CALLS += 1
        try:
            req = urllib.request.Request(url, headers=headers)
            with urllib.request.urlopen(req, timeout=60) as r:
                return json.load(r).get("offers", [])
        except urllib.error.HTTPError as e:
            body = e.read()[:300]
            if e.code in (429, 500, 502, 503, 504) and attempt < retries - 1:
                back = 2 ** attempt * 3
                log.warning("HTTP %s, retrying in %ss", e.code, back)
                time.sleep(back)
                continue
            raise RuntimeError(f"Vast API HTTP {e.code}: {body!r}") from e
        except (urllib.error.URLError, TimeoutError) as e:
            if attempt < retries - 1:
                time.sleep(2 ** attempt * 3)
                continue
            raise RuntimeError(f"Vast API unreachable: {e}") from e
    return []


def offers_for_machines(machine_ids) -> list:
    """All on-demand offers for the given machines, each tagged with `_available`.

    Two Vast quirks (verified against the cloud.vast.ai page):
      * Multi-id queries (`machine_id: {in: [...]}`) are randomly sampled for anonymous
        callers, but a single-id query reliably returns every offer for that machine,
        so we ask one machine at a time.
      * The `rentable` field in a plain query is not trustworthy (it reads False for
        offers the page shows with a RENT button). Only a query *filtered* on
        `rentable=true` reliably returns the currently available offers.
    A machine that comes back empty is re-checked once before being treated as
    offline/delisted."""
    out = []
    for m in machine_ids:
        q = {"machine_id": {"eq": m}, "type": "ask"}
        offers = search(q) or search(q)
        if offers:
            avail = {o["id"] for o in search({**q, "rentable": {"eq": True}})}
            for o in offers:
                o["_available"] = o["id"] in avail
        out.extend(offers)
    seen, uniq = set(), []
    for o in out:
        if o["id"] not in seen:
            seen.add(o["id"])
            uniq.append(o)
    return uniq
