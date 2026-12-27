# NYC Taxi Data Engineering Pipeline

An end-to-end data engineering project that processes NYC Yellow Taxi trip data using Python, PySpark, BigQuery, and Looker Studio.

## Project Overview

This project implements a multi-layer data processing pipeline to clean, validate, transform, and aggregate taxi trip data for analytical reporting.

## Architecture

Raw NYC Taxi Data → Bronze → Silver → Gold → BigQuery → Looker Studio

## Technology Stack

- **Python**
- **Apache Spark (PySpark)**
- **Parquet**
- **Google BigQuery**
- **Looker Studio**
- **SQL**

## Data Pipeline

### Bronze Layer
- Reads the raw taxi trip Parquet file and taxi zone lookup CSV.
- Stores structured data in Parquet format.

### Silver Layer
- Validates trip records and identifies invalid data.
- Quarantines invalid records.
- Creates derived fields such as trip duration and pickup date.

### Gold Layer
Creates analytical datasets for:
- Daily trip summaries
- Payment analysis
- Pickup zone analysis
- Drop-off zone analysis
- Hourly trip analysis
- Revenue analysis

### BigQuery and Dashboard
Gold-layer datasets were manually uploaded to BigQuery for analytical querying. Looker Studio was used to visualize KPIs, daily trends, payment patterns, and zone-level metrics.

## Project Structure

```text
GCP/
├── src/
│   ├── bronze_layer.py
│   ├── silver_layer.py
│   ├── gold_layer.py
│   ├── inspect_taxi_data.py
│   ├── test_parquet_write.py
│   └── test_spark.py
├── data/                 # Local data; excluded from Git
├── export_gold_to_csv.py
├── app.py
├── .gitignore
└── README.md
```

## Running the Project

1. Install Python and configure a compatible local PySpark environment.
2. Obtain the NYC Yellow Taxi dataset and taxi zone lookup file.
3. Place the input files in the expected `data/raw/` paths.
4. Run the Bronze, Silver, and Gold scripts in sequence.
5. Upload the Gold datasets to BigQuery.
6. Connect the BigQuery tables to Looker Studio.

Check the source scripts for the exact input paths, output paths, and dependencies.

## Implementation Notes

- PySpark transformations run locally.
- Gold datasets are uploaded to BigQuery manually.
- Google Cloud Storage integration and automated cloud ingestion are not implemented in this version.
- Raw data and generated outputs are excluded from Git to keep the repository lightweight.

## Future Improvements

- Automate data loading into BigQuery.
- Integrate Google Cloud Storage.
- Add automated data quality tests and pipeline orchestration.

## Live Dashboard

Explore the interactive NYC Taxi Analytics dashboard built using Looker Studio.

**[View the Live Dashboard](https://datastudio.google.com/reporting/02ecb5d8-c413-4652-a107-015a89b75af7)
