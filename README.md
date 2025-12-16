# CryptoStream

A real-time cryptocurrency data pipeline that streams market data from CoinMarketCap through a modern data stack.

## Architecture

```mermaid
graph LR
    A[Web Scraper] -->|Raw Data| B[Kafka]
    B -->|Stream| C[Spark Streaming]
    C -->|Processed Data| D[(PostgreSQL)]
    E[Airflow] -->|Orchestration| A
    E -->|Orchestration| C
```

## Components

1. **Web Scraper** (`scraper/`)
   - Python script that scrapes CoinMarketCap
   - Publishes data to Kafka topic
   - Containerized for reliability

2. **Kafka** (`kafka/`)
   - Message broker for data streaming
   - Handles data buffering and delivery
   - Runs in Docker container

3. **Spark Streaming** (`spark/`)
   - Real-time data processing
   - Data cleansing and transformation
   - JDBC connection to PostgreSQL
   - Containerized Spark environment

4. **PostgreSQL** (`database/`)
   - Persistent storage for crypto data
   - Initialized with required schema
   - Docker container for portability

5. **Airflow** (`airflow_dags/`)
   - Workflow orchestration
   - Manages scraper and Spark jobs
   - Containerized for isolation

## Setup & Usage

1. Start the database:
   ```bash
   cd database
   docker-compose up -d
   ```

2. Start Kafka:
   ```bash
   cd kafka
   docker-compose up -d
   ```

3. Start Airflow:
   ```bash
   cd airflow_dags
   docker-compose up -d
   ```

4. Access the Airflow UI at http://localhost:8080 to monitor the DAG:
   - DAG Name: `cryptostream`
   - Schedule: Every 10 minutes
   - Components: Scraper → Spark Streaming

## Data Flow

1. The scraper collects cryptocurrency data from CoinMarketCap
2. Data is published to Kafka topic `crypto_topic`
3. Spark Streaming processes the data:
   - Cleans price, market cap, and volume data
   - Converts string values to numeric types
4. Processed data is stored in PostgreSQL table `crypto_prices`

## Development

- Python requirements in `scraper/requirements.txt`
- Docker Compose files for each component
- Spark JAR dependencies handled via `spark-submit`
- PostgreSQL schema in `database/init.sql`

## Notes

- All components run in Docker for consistency
- Inter-container communication via Docker networks
- Checkpointing enabled for Spark Streaming
- Error handling and retries implemented