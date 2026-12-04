# LOGISTREAM — Cold Chain Fleet Telemetry & Logistics Monitor

Real-time streaming and batch Lakehouse pipeline for monitoring fleet telemetry and logistics operations, built for the DEPI Data Engineering track.

## System Architecture

![System Architecture](./project%20files/System%20Architecture.jpeg)

### Pipeline Flow
- **Source & Simulation:** Logistics dataset (`Transportation and Logistics Tracking Dataset.xlsx`) fed into `simulator.py` (`Python Simulator`) to stream JSON telemetry events into `Apache Kafka`.
- **Ingestion & Routing (`Dual Consumer`):** `dual_consumer.py` (alongside `consumer.py` and `hbase_consumer.py`) routes real-time events via **Streaming** to `Apache HBase Storage` and via **Batch** (`Raw JSON`) to `MinIO (Bronze Layer)`.
- **Lakehouse Processing (`Apache Spark`):** `spark_lakehouse.py` and `spark_dwh.py` transform raw telemetry into curated **Star Schema** Parquet tables stored in `MinIO (Gold Layer)` and exported via `export_dwh.py` / `read_dwh.py`.
- **Orchestration (`Apache Airflow`):** `airflow/` DAGs coordinate scheduled pipeline runs and health checks across the Docker environment.
- **Dashboards & BI:** Live telemetry exposed via `app.py` (`Streaming Dashboard` on Streamlit) and historical SLA/KPI analytics in Power BI.

## Project Structure

- `project files/` — Project documentation, architecture diagram (`System Architecture.jpeg`), presentation (`LogiStream Presentation.pptx`), roadmap infographic (`LogiStream Infographic.pdf`), proposal, requirements, literature review, and QA/Design report (`LogiStream_DEPI_Documentation.pdf`)
- `LogiStream IoT Data Pipeline/airflow/` — Airflow DAGs and orchestration scripts
- `LogiStream IoT Data Pipeline/dwh_export/` — Curated Gold Layer Parquet export files (`fact_telemetry`, `dim_*`, `latest_status`)
- `LogiStream IoT Data Pipeline/simulator.py` — Telemetry event simulator
- `LogiStream IoT Data Pipeline/consumer.py`, `dual_consumer.py`, `hbase_consumer.py` — Stream consumers for HBase and MinIO
- `LogiStream IoT Data Pipeline/spark_lakehouse.py`, `spark_dwh.py` — Apache Spark Bronze-to-Gold processing scripts
- `LogiStream IoT Data Pipeline/export_dwh.py`, `read_dwh.py` — Lakehouse export and query scripts
- `LogiStream IoT Data Pipeline/app.py` — Real-time Streamlit monitoring dashboard
- `LogiStream IoT Data Pipeline/docker-compose.yml` — Service definitions for the Docker environment
- `LogiStream IoT Data Pipeline/requirements.txt` — Python package dependencies

## How to Run

1. **Navigate to the pipeline directory & install dependencies:**
   ```bash
   cd "LogiStream IoT Data Pipeline"
   pip install -r requirements.txt