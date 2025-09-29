## ETL Weather Pipeline with Airflow & Astronomer
📌 Project Overview

This project demonstrates an ETL (Extract, Transform, Load) pipeline built on Apache Airflow, deployed locally using Astronomer (Astro CLI).
The pipeline extracts current weather data from the Open-Meteo API
, transforms it into a structured format, and loads it into a PostgreSQL database running inside the same Astro environment.

This setup simulates a production-grade data pipeline, where Airflow handles orchestration, Astronomer provides a managed Airflow environment, and Postgres serves as the data warehouse.

⚙️ Pipeline Workflow

Extract – Fetches real-time weather data (temperature, windspeed, direction, weather code) from the Open-Meteo API.

Transform – Parses the API JSON response into a structured Python dictionary.

Load – Inserts the processed data into a PostgreSQL table (weather_data) for storage and analysis.

🛠️ Tech Stack

Astronomer (Astro CLI) – Local Airflow development & deployment

Apache Airflow – DAG scheduling and task orchestration

Open-Meteo API – Public weather API (no API key required)

PostgreSQL – Database to persist weather data

Docker – Containerized Airflow + Postgres environment
