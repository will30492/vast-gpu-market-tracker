# Vast.ai GPU Market Tracker

I want to rent out my home server's spare GPU time on [Vast.ai](https://vast.ai), but I had no idea what to charge. Vast shows you current listings, not how fast GPUs actually rent at a given price. So I built a tracker that watches the whole marketplace and works it out from the data.

It's been running nonstop on my home server since late October 2026. As of early December it has completed over 11,000 full market scans. The daily numbers it produces are published in [vast-gpu-market-data](https://github.com/will30492/vast-gpu-market-data).

## What it does

- **Scans the entire Vast marketplace every 5 minutes** (around 9,600 machines and 33,000 offers, every GPU model) and records every change between scans: rentals starting and ending, price changes, machines appearing and disappearing.
- **Pricing model.** For each price band it measures how long GPUs sit idle before renting, then uses Little's law to estimate average rental length. From those two numbers it estimates occupancy and profit per hour at each price, after Vast's fee and electricity.
- **Forecasts demand by hour.** For each GPU model it fits three models (no change, repeat the last 24 hours, and Holt-Winters with a daily or weekly cycle) and keeps whichever one wins a held-out backtest. Each forecast comes with an 80% range and a confidence label.
- **"What rents" analysis.** For RTX 4090s it compares occupancy across specs (verified vs. unverified, datacenter, reliability, network speed, RAM, PCIe, country) with price controlled for, so you can see which specs actually matter.
- **Payback calculator** for every GPU model, from current earnings and street prices. I use it to decide what hardware to buy next.
- **Alerts** when my machine gets rented, released or undercut, or goes offline. They can be pushed to a phone through ntfy.sh, Discord or a webhook.

## Stack

Python 3.12 standard library only (no pip installs), SQLite in WAL mode, a small built-in HTTP server and a Chart.js dashboard, all running in Docker.

## Run it

```bash
docker compose up -d          # dashboard on http://localhost:8787
# or without Docker:
python3 main.py run           # market feed + alerts + dashboard
python3 main.py market        # one market scan right now
```

A Vast API key is optional. Set `VAST_API_KEY` to unlock your own machine's real earnings and Vast's official market history. Everything else works without one.

## How the data works

The main feed is a public mirror of the Vast marketplace that refreshes about once a minute. It's one ~4 MB download instead of thousands of rate-limited API calls. I checked it against direct Vast API queries, and 48 of 50 machines matched exactly (the other two were multi-GPU boxes changing state mid-check).

A few things I learned along the way:
- Vast's anonymous search API randomly samples results (around 60-70% of matches), so you can't count the market from it.
- The fee is added on top of the host's price, so hosts earn about 75% of what renters pay.
- The "share rented at each price" curve looks better at high prices than it really is, because renters keep their old rate when a host raises the price later. The pricing model avoids this by using wait times instead.

## Database tables

`mkt_state` (latest state of every machine), `mkt_events` (every change between scans), `mkt_stats` (per-model counts, utilization and price percentiles per scan), plus my own machine's history, alerts and settings. Raw data is kept for 30 days, then thinned to hourly.
