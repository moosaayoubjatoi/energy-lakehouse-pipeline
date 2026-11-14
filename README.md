# Azure Energy Pipeline (work in progress)

A small Azure data pipeline on German electricity data from
[SMARD](https://www.smard.de) (Bundesnetzagentur, open data, no API key).

**Plan**
1. Azure Data Factory copies hourly electricity consumption and generation
   from the SMARD API into Azure Data Lake Storage (raw / bronze).
2. An Azure Databricks notebook (PySpark) cleans it into Delta tables
   (silver) and builds daily summaries (gold).
3. A simple dashboard on the gold tables.

Status: set-up. Built step by step; a beginner guide (PDF) follows in `docs/`.
