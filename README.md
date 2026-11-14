# Cheap & Green Power: Germany (work in progress)

**When is electricity cheapest and greenest tomorrow?** A public page that
answers this for Germany, built on an Azure data pipeline.

Data: [SMARD](https://www.smard.de) (Bundesnetzagentur, open data, no API key):
hourly day-ahead electricity prices (incl. tomorrow), solar and wind generation,
total consumption.

**Plan**
1. **Ingest:** Azure Data Factory copies the SMARD data every day into
   Azure Data Lake Storage Gen2 (raw / bronze layer, JSON unchanged).
2. **Transform:** an Azure Databricks notebook (PySpark) cleans it into Delta
   tables (silver) and builds hourly and daily tables (gold): price, renewable
   share, cheapest and greenest hours.
3. **Serve:** a public page showing tomorrow's best hours, plus history.
4. **Cost control:** budget alert, auto-terminating single-node cluster.

Status: set-up. Built step by step; a beginner guide (PDF) follows in `docs/`.
