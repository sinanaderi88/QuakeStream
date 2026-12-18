# QuakeStream

### A Near-Real-Time Earthquake Data Pipeline

QuakeStream is a data engineering project that collects earthquake events from the USGS earthquake feed and processes them through an event-streaming pipeline.

The project uses Apache Kafka to transport incoming events, Python to validate and enrich the data, and ClickHouse to store processed records for analytical queries. Apache Superset is used to explore the resulting data and build visualizations.

The main objective was to build and test a practical streaming workflow, including event version handling, geographic enrichment, and reliable message processing.

## Architecture

The pipeline separates data ingestion, message streaming, event processing, and analytical storage into independent components.

```mermaid
flowchart LR
    USGS["USGS Earthquake Feed<br/>GeoJSON"] -->|"Poll every 60 seconds"| P["Python Producer"]

    P -->|"Publish JSON events"| K[("Apache Kafka<br/>earthquakes.raw")]

    K -->|"Consume messages"| C["Python Consumer"]

    C --> V["Validation &<br/>Normalization"]
    V --> G["Geographic<br/>Enrichment"]

    G -->|"Insert processed events"| CH[("ClickHouse<br/>earthquake_events")]

    CH -->|"SQL queries"| S["Apache Superset"]

    S --> D["Charts &<br/>Dashboard"]

    NE[("Natural Earth<br/>Country Boundaries")] -.->|"Local reference data"| G
```

**Component responsibilities:**

- **USGS:** Provides earthquake event data through its GeoJSON feed.
- **Producer:** Polls the source, tracks event versions, and publishes messages to Kafka.
- **Kafka:** Buffers and transports events between ingestion and processing.
- **Consumer:** Validates, normalizes, and enriches events before storing them.
- **Natural Earth + Shapely:** Provide local geographic enrichment by assigning continents from event coordinates.
- **ClickHouse:** Stores processed earthquake events for analytical queries.
- **Superset:** Connects to ClickHouse to explore and visualize earthquake activity.

## Technology Stack

| Technology | Role |
|---|---|
| Python | Data extraction and processing |
| USGS GeoJSON Feed | Earthquake event source |
| Apache Kafka | Event streaming and message delivery |
| Shapely | Geographic point-in-polygon operations |
| Natural Earth | Country boundary reference data |
| ClickHouse | Analytical data storage |
| Apache Superset | Data exploration and visualization |

## How It Works

1. **Extraction:** A Python producer polls the USGS `all_hour.geojson` feed every 60 seconds.
2. **Publishing:** New and updated events are serialized as JSON and published to the `earthquakes.raw` Kafka topic.
3. **Consumption:** A Python consumer reads messages from Kafka and validates and normalizes the event fields.
4. **Geographic enrichment:** Shapely checks each event's coordinates against a locally stored Natural Earth country-boundary dataset and assigns a continent.
5. **Storage:** Processed events are inserted into ClickHouse.
6. **Visualization:** Superset connects to ClickHouse to support analytical queries and visual exploration.

## Repository Structure

```text
QuakeStream/
├── data/
│   ├── raw/                 # Local feed samples (excluded from Git)
│   └── reference/           # Natural Earth boundary data
├── docs/                    # Project documentation
├── logs/                    # Application logs (excluded from Git)
├── sql/
│   └── create_tables.sql    # ClickHouse database and table definition
├── src/
│   ├── producer/
│   │   └── usgs_producer.py
│   └── consumer/
│       ├── earthquake_consumer.py
│       └── geo_enrichment.py
├── tests/
│   ├── test_geo_enrichment.py
│   └── test_producer_dedup.py
├── .env.example
├── .gitignore
├── requirements.txt
└── requirements-lock.txt
```

## Setup and Configuration

### Prerequisites

- Python 3.12+
- Apache Kafka 4.x
- ClickHouse
- Apache Superset (optional, for visualization)

Kafka and ClickHouse should be running and accessible before starting the pipeline.

### 1. Get the project

```bash
git clone <repository-url>
cd QuakeStream
```

### 2. Create a virtual environment

```bash
python3 -m venv .venv
source .venv/bin/activate
```

### 3. Install Python dependencies

```bash
pip install -r requirements.txt
```

### 4. Configure the environment

```bash
cp .env.example .env
```

Update `.env` with the connection settings for your Kafka and ClickHouse instances. In particular, set the correct ClickHouse password.

### 5. Create the Kafka topic

For the single-node development setup used in this project:

```bash
kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --if-not-exists \
  --topic earthquakes.raw \
  --partitions 1 \
  --replication-factor 1
```

### 6. Create the ClickHouse table

```bash
clickhouse-client --multiquery < sql/create_tables.sql
```

### 7. Start the producer

From the project root:

```bash
python -m src.producer.usgs_producer
```

### 8. Start the consumer

Open a second terminal, activate the virtual environment, and run:

```bash
python -m src.consumer.earthquake_consumer
```

The producer and consumer run independently. The producer fetches events from USGS, while the consumer processes Kafka messages and writes them to ClickHouse.

## Data Processing and Reliability

A few implementation decisions are worth noting:

- **Event version handling:** The producer tracks pending and successfully delivered event versions in memory. This prevents older versions from being published after newer versions during the current process lifetime.
- **Manual offset commits:** Automatic Kafka commits are disabled. The consumer commits an offset after a successful ClickHouse insert.
- **At-least-once processing:** If a database insert succeeds but the subsequent Kafka offset commit fails, the message may be processed again. The pipeline therefore does not claim exactly-once delivery.
- **Version-aware storage:** The ClickHouse table uses `ReplacingMergeTree(updated_time_ms)` so newer versions of an event can replace older versions during background merges. Use `FINAL` when a query requires deduplicated results before those merges have completed.

## Geographic Enrichment

Earthquake coordinates are mapped to continents using Shapely and the Natural Earth Admin 0 country-boundary dataset.

The geographic reference data is stored locally, so the consumer does not need to call an external geocoding service for each event. Events that do not fall within a recognized land boundary, including offshore earthquakes, are assigned the continent value `Unknown`.

## Running the Tests

Run the tests from the project root with the virtual environment activated:

```bash
PYTHONPATH=. python tests/test_geo_enrichment.py
PYTHONPATH=. python tests/test_producer_dedup.py
```

The tests cover continent assignment for representative geographic locations and the producer's event-version handling logic.

## Current Scope and Limitations

QuakeStream is a single-node development project intended to demonstrate the core components of an event-streaming pipeline.

- The USGS feed is polled every 60 seconds. The pipeline is near-real-time, but event availability and delivery are subject to the source feed's update cycle.
- Kafka runs with one broker, one partition, and a replication factor of one. This setup does not provide high availability.
- Producer version-tracking state is kept in memory and is lost when the producer restarts.
- ClickHouse replacement of older event versions happens during background merges, rather than immediately at insert time.
- Invalid messages are logged and skipped; a dedicated dead-letter queue has not been implemented.

## Data Sources

- [USGS Earthquake Feeds](https://earthquake.usgs.gov/earthquakes/feed/)
- [Natural Earth Data](https://www.naturalearthdata.com/)
