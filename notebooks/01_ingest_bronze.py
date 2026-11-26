# Databricks notebook source
# MAGIC %md
# MAGIC # 01 Ingest (bronze)
# MAGIC Downloads hourly SMARD data and stores the raw JSON files unchanged in the
# MAGIC Unity Catalog volume `workspace.energy.raw`. Nothing is cleaned here.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.energy;
# MAGIC CREATE VOLUME IF NOT EXISTS workspace.energy.raw;

# COMMAND ----------

import json
import os
import time
from datetime import datetime, timezone

import requests

BASE = "https://www.smard.de/app/chart_data"
VOLUME = "/Volumes/workspace/energy/raw"

# SMARD filter id -> (short name, region)
SERIES = {
    4169: ("price_day_ahead", "DE-LU"),  # EUR/MWh, includes tomorrow
    4068: ("solar", "DE"),               # MWh
    4067: ("wind_onshore", "DE"),        # MWh
    1225: ("wind_offshore", "DE"),       # MWh
    410: ("consumption", "DE"),          # MWh
    # Forecasts (published the evening before), needed for tomorrow's green share
    125: ("fc_solar", "DE"),             # MWh
    123: ("fc_wind_onshore", "DE"),      # MWh
    3791: ("fc_wind_offshore", "DE"),    # MWh
    122: ("fc_total", "DE"),             # MWh, total forecast generation
}
WEEKS_TO_FETCH = 2  # last 2 weekly files, so a week boundary never cuts off tomorrow

session = requests.Session()


def get_json(url, tries=4):
    """GET a URL and return JSON; retry on temporary errors (2/4/8 s backoff)."""
    for attempt in range(tries):
        try:
            r = session.get(url, timeout=30)
            if r.status_code == 200:
                return r.json()
            if r.status_code not in (429, 500, 502, 503, 504):
                r.raise_for_status()
        except requests.RequestException:
            if attempt == tries - 1:
                raise
        time.sleep(2 ** (attempt + 1))
    raise RuntimeError(f"Failed after {tries} tries: {url}")


run_ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
saved = []

for filter_id, (name, region) in SERIES.items():
    index = get_json(f"{BASE}/{filter_id}/{region}/index_hour.json")
    for week_ts in index["timestamps"][-WEEKS_TO_FETCH:]:
        url = f"{BASE}/{filter_id}/{region}/{filter_id}_{region}_hour_{week_ts}.json"
        data = get_json(url)
        folder = f"{VOLUME}/{name}"
        os.makedirs(folder, exist_ok=True)
        path = f"{folder}/{name}_{week_ts}_{run_ts}.json"
        with open(path, "w") as f:
            json.dump({"source_url": url, "fetched_utc": run_ts, "payload": data}, f)
        saved.append((name, week_ts, len(data["series"]), path))

for row in saved:
    print(row)
print(f"Saved {len(saved)} files.")
