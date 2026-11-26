# Cheap & Green Power: Germany

**When is electricity cheapest and greenest tomorrow?** A public page that
answers this for Germany, hour by hour, built on a Databricks lakehouse
pipeline (bronze → silver → gold) that runs by itself every evening.

**Live page: [cheap-green-power.streamlit.app](https://cheap-green-power.streamlit.app)**

![Dashboard](docs/dashboard.jpg)

## How it works

```
SMARD (Bundesnetzagentur open data)
   │  every day 20:00 Berlin: Databricks job "energy-lakehouse-daily" (serverless)
   ▼
01_ingest_bronze  raw JSON, unchanged     → volume workspace.energy.raw
   ▼
02_silver         1 row per series+hour,  → Delta table silver_readings (MERGE)
                  newest download wins,
                  data-quality checks
   ▼
03_gold           hourly + daily answers  → Delta tables gold_hourly, gold_daily
   │  every day ~20:40 Berlin: GitHub Actions "export"
   ▼
export_gold.py    SQL Statement API → CSV → branch "data" of this repo
   ▼
Streamlit page    reads the CSV files and shows tomorrow's best hours + history
```

**Data:** [SMARD](https://www.smard.de) (Bundesnetzagentur | SMARD.de, CC BY 4.0,
no API key), hourly: day-ahead price (DE-LU, incl. tomorrow), actual solar,
wind onshore/offshore and consumption, and the generation forecasts for solar,
wind onshore/offshore and total. Forecasts are needed because tomorrow's actual
generation does not exist yet.

**Renewable share** = forecast (solar + wind onshore + wind offshore) / forecast
total generation, so the past and tomorrow are computed the same way.
**Best hour** = the hour with the lowest sum of its price rank and its green
rank in that day (ties: cheaper hour wins).

## Repository

| Path | What it is |
|---|---|
| `notebooks/01_ingest_bronze.py` | Downloads 9 SMARD series (last 2 weekly files each), stores raw JSON + source URL + download time |
| `notebooks/02_silver.py` | Explode, deduplicate, quality checks (price −500…4000 €/MWh, no negative MWh), `MERGE` into Delta |
| `notebooks/03_gold.py` | Pivot, Berlin time, renewable share, ranks; `gold_hourly` and `gold_daily` |
| `export/export_gold.py` | Reads gold through the Databricks SQL Statement API and writes CSV |
| `.github/workflows/export.yml` | Daily export, unit tests, pushes CSV to branch `data` |
| `dashboard/app.py` | Streamlit page |
| `tests/` | Unit tests for the export (no network) |
| `docs/` | Beginner project guide (PDF) and screenshot |

## Run it yourself

1. Databricks Free Edition: import the three notebooks, run them in order
   (or create a job with three tasks and a daily schedule).
2. Create a personal access token (Settings → Developer) and add the GitHub
   Actions secrets `DATABRICKS_HOST` and `DATABRICKS_TOKEN`.
3. Locally: `pip install -r requirements.txt`, `python -m pytest`,
   `streamlit run dashboard/app.py`.

## Limits

- Databricks Free Edition: serverless only, daily fair-use quota, no
  commercial use; an inactive account may be deleted.
- SMARD sometimes has gaps (e.g. no prices for 21.11.2026); missing days are
  skipped and filled automatically if SMARD adds them later.
- The renewable share is based on the TSOs' forecasts, not on measured values.
