# Game Telemetry Data Platform

An end-to-end, open-source streaming data platform simulating and analyzing game player telemetry events.

## Architecture

1. **FastAPI (`ingestion_api`)**: Receives events
2. **Kafka**: Event message broker queue
3. **Apache Spark (`spark_pipeline`)**: Streams, transforms & writes to Data Lake safely
4. **Data Lake**: Partitioned Parquet files stored locally
5. **DuckDB**: Performs aggregations via DuckDB query engine
6. **Streamlit (`dashboard`)**: Real-time Data Visualization
7. **Airflow**: Pipeline Orchestration

## How to Run

1. Make sure Docker and Docker Compose are installed.
2. In this root directory, simply run:
```bash
docker-compose up --build -d
```
3. Wait for all containers to pull, build, and start up.
4. Services will be available at:
   - Dashboard (Streamlit): [http://localhost:8501](http://localhost:8501)
   - Airflow Orchestrator: [http://localhost:8080](http://localhost:8080)
   - Ingestion API (FastAPI): [http://localhost:8000/docs](http://localhost:8000/docs)

The `data_generator` will automatically start pushing mock telemetry data into the API, which flows into Kafka and then Spark Streaming. Give it a minute, then check the Dashboard!
