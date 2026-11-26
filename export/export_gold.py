"""Export the gold tables from Databricks to CSV files.

Runs in GitHub Actions after the daily Databricks job. It sends two SQL
queries through the Databricks SQL Statement API (REST) and writes
data/gold_hourly.csv and data/gold_daily.csv, which the Streamlit page reads.

Needs two environment variables (GitHub Actions secrets, never committed):
  DATABRICKS_HOST   e.g. https://dbc-xxxx.cloud.databricks.com
  DATABRICKS_TOKEN  a personal access token
"""

import csv
import os
import sys
import time
from pathlib import Path

import requests

OUT_DIR = Path(__file__).resolve().parent.parent / "data"
DAYS_OF_HISTORY = 90

QUERIES = {
    "gold_hourly.csv": f"""
        SELECT date_berlin, hour_berlin, ts_utc, price_eur_mwh, renewable_share_fc,
               fc_renewable_mwh, fc_total_mwh, price_rank, green_rank, best_score
        FROM workspace.energy.gold_hourly
        WHERE date_berlin >= date_sub(current_date(), {DAYS_OF_HISTORY})
        ORDER BY ts_utc""",
    "gold_daily.csv": f"""
        SELECT date_berlin, hours, avg_price_eur_mwh, min_price_eur_mwh, cheapest_hour,
               avg_renewable_share_fc, greenest_hour, best_hour
        FROM workspace.energy.gold_daily
        WHERE date_berlin >= date_sub(current_date(), {DAYS_OF_HISTORY})
        ORDER BY date_berlin""",
}


class Databricks:
    def __init__(self, host, token):
        self.host = host.rstrip("/")
        self.s = requests.Session()
        self.s.headers["Authorization"] = f"Bearer {token}"

    def _call(self, method, path, **kw):
        r = self.s.request(method, self.host + path, timeout=60, **kw)
        r.raise_for_status()
        return r.json()

    def warehouse_id(self):
        """Free Edition has one SQL warehouse; use the first one."""
        warehouses = self._call("GET", "/api/2.0/sql/warehouses").get("warehouses", [])
        if not warehouses:
            raise RuntimeError("No SQL warehouse found in the workspace")
        return warehouses[0]["id"]

    def query(self, warehouse_id, sql, max_wait_s=600):
        """Run SQL; return (column names, rows). Waits while the warehouse starts."""
        res = self._call("POST", "/api/2.0/sql/statements", json={
            "warehouse_id": warehouse_id, "statement": sql,
            "wait_timeout": "30s", "disposition": "INLINE", "format": "JSON_ARRAY",
        })
        waited = 0
        while res["status"]["state"] in ("PENDING", "RUNNING"):
            if waited >= max_wait_s:
                raise TimeoutError("SQL statement did not finish in time")
            time.sleep(5)
            waited += 5
            res = self._call("GET", f"/api/2.0/sql/statements/{res['statement_id']}")
        if res["status"]["state"] != "SUCCEEDED":
            raise RuntimeError(f"SQL failed: {res['status']}")
        columns = [c["name"] for c in res["manifest"]["schema"]["columns"]]
        rows = list(res.get("result", {}).get("data_array") or [])
        # Large results come in chunks; follow the links until all rows are read
        next_link = res.get("result", {}).get("next_chunk_internal_link")
        while next_link:
            chunk = self._call("GET", next_link)
            rows += chunk.get("data_array") or []
            next_link = chunk.get("next_chunk_internal_link")
        return columns, rows


def write_csv(path, columns, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(columns)
        w.writerows(["" if v is None else v for v in row] for row in rows)


def main():
    host, token = os.environ.get("DATABRICKS_HOST"), os.environ.get("DATABRICKS_TOKEN")
    if not host or not token:
        sys.exit("Set DATABRICKS_HOST and DATABRICKS_TOKEN")
    db = Databricks(host, token)
    wh = db.warehouse_id()
    for filename, sql in QUERIES.items():
        columns, rows = db.query(wh, sql)
        if not rows:
            sys.exit(f"{filename}: query returned no rows, not overwriting")
        write_csv(OUT_DIR / filename, columns, rows)
        print(f"{filename}: {len(rows)} rows")


if __name__ == "__main__":
    main()
