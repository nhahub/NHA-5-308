# LOGISTREAM — Cold Chain Fleet Telemetry & Logistics Monitor

Real-time streaming and batch data pipeline for monitoring cold chain fleet telemetry and logistics operations, built for the DEPI Data Engineering track.

## System Architecture

![System Architecture](https://raw.githubusercontent.com/nhahub/NHA-5-308/main/fleet-iot-monitor/project%20files/System%20Architecture.jpeg)

### Pipeline Flow
- **Source & Simulation:** Logistics dataset (`Excel`) fed into `simulator.py` (`Python Simulator`) to stream telemetry events into `Apache Kafka`.
- **Ingestion & Routing (`Dual Consumer`):** `dual_consumer.py` (alongside `consumer.py` and `hbase_consumer.py`) routes real-time events via **Streaming** to `Apache HBase Storage` and via **Batch** (`Raw JSON`) to `MinIO Data Lake`.
- **Processing & Warehouse (`Apache Spark`):** `spark_lakehouse.py` and `spark_dwh.py` transform data into analytical tables (`Star Schema`) stored in `MinIO Data Warehouse` and exported via `export_dwh.py` / `read_dwh.py`.
- **Orchestration (`Apache Airflow`):** `airflow/` DAGs coordinate scheduled pipeline runs and health checks across the stack.
- **Dashboards & BI:** Real-time and analytical insights exposed through `app.py` (`Streaming Dashboard`) and `fleet-iot-monitor/project files/Fleet_Analytics.pbix` (`Analysis Dashboard`).

## Project Structure

- `fleet-iot-monitor/airflow/` — Airflow DAGs and orchestration scripts
- `fleet-iot-monitor/dwh_export/` — Data warehouse export files and scripts
- `fleet-iot-monitor/project files/` — Architecture diagram (`System Architecture.jpeg`), Power BI report (`Fleet_Analytics.pbix`), proposal, and requirements documents
- `fleet-iot-monitor/simulator.py` — Telemetry event simulator
- `fleet-iot-monitor/consumer.py`, `dual_consumer.py`, `hbase_consumer.py` — Stream consumers for HBase and MinIO
- `fleet-iot-monitor/spark_lakehouse.py`, `spark_dwh.py` — Apache Spark batch/lakehouse processing scripts
- `fleet-iot-monitor/export_dwh.py`, `read_dwh.py` — Warehouse export and query scripts
- `fleet-iot-monitor/app.py` — Monitoring dashboard application
- `fleet-iot-monitor/docker-compose.yml` — Service definitions for the Docker environment
- `fleet-iot-monitor/requirements.txt` — Python package dependencies

## How to Run

1. **Install dependencies:**
   ```bash
   pip install -r requirements.txt