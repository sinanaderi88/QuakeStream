import json
import logging
import os
import signal
import time
from datetime import datetime, timezone

import clickhouse_connect
from confluent_kafka import Consumer
from dotenv import load_dotenv

from src.consumer.geo_enrichment import ContinentEnricher


load_dotenv()

KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"
)
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "earthquakes.raw")
KAFKA_GROUP_ID = "quakestream-clickhouse-sink"

CLICKHOUSE_HOST = os.getenv("CLICKHOUSE_HOST", "172.17.0.1")
CLICKHOUSE_PORT = int(os.getenv("CLICKHOUSE_PORT", "8123"))
CLICKHOUSE_USER = os.getenv("CLICKHOUSE_USER", "default")
CLICKHOUSE_PASSWORD = os.getenv("CLICKHOUSE_PASSWORD", "")
CLICKHOUSE_DATABASE = "quakestream"
CLICKHOUSE_TABLE = "earthquake_events"

running = True

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler("logs/consumer.log"),
    ],
)

logger = logging.getLogger(__name__)

COLUMNS = [
    "event_id",
    "magnitude",
    "place",
    "event_time",
    "updated_time_ms",
    "longitude",
    "latitude",
    "depth_km",
    "continent",
    "event_url",
    "status",
    "event_type",
    "source",
    "ingested_at",
]


def handle_shutdown(signum, frame):
    global running
    logger.info("Shutdown signal received.")
    running = False


signal.signal(signal.SIGINT, handle_shutdown)
signal.signal(signal.SIGTERM, handle_shutdown)


def create_clickhouse_client():
    return clickhouse_connect.get_client(
        host=CLICKHOUSE_HOST,
        port=CLICKHOUSE_PORT,
        username=CLICKHOUSE_USER,
        password=CLICKHOUSE_PASSWORD,
        database=CLICKHOUSE_DATABASE,
    )


def create_kafka_consumer():
    config = {
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "group.id": KAFKA_GROUP_ID,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
    }

    return Consumer(config)


def to_utc_datetime(timestamp_ms):
    if isinstance(timestamp_ms, bool) or not isinstance(
        timestamp_ms, (int, float)
    ):
        raise ValueError("Invalid event timestamp.")

    return datetime.fromtimestamp(
        timestamp_ms / 1000,
        tz=timezone.utc,
    )


def normalize_event(event, enricher):
    longitude = float(event["longitude"])
    latitude = float(event["latitude"])
    depth = float(event["depth_km"])

    continent = enricher.get_continent(longitude, latitude)

    event_time = to_utc_datetime(event["event_time"])
    updated_time_ms = int(event["updated_time"])

    ingested_at = datetime.fromisoformat(
        event["ingested_at"].replace("Z", "+00:00")
    )

    if ingested_at.tzinfo is None:
        ingested_at = ingested_at.replace(tzinfo=timezone.utc)

    magnitude = event.get("magnitude")
    if magnitude is not None:
        magnitude = float(magnitude)

    return [
        event["event_id"],
        magnitude,
        event.get("place"),
        event_time,
        updated_time_ms,
        longitude,
        latitude,
        depth,
        continent,
        event.get("event_url"),
        event.get("status"),
        event.get("event_type"),
        event.get("source", "USGS"),
        ingested_at,
    ]


def process_message(message, client, enricher):
    event = json.loads(message.value().decode("utf-8"))
    row = normalize_event(event, enricher)

    client.insert(
        CLICKHOUSE_TABLE,
        [row],
        column_names=COLUMNS,
    )

    return event["event_id"]


def run():
    if not CLICKHOUSE_PASSWORD:
        raise RuntimeError(
            "CLICKHOUSE_PASSWORD environment variable is not set."
        )

    consumer = create_kafka_consumer()
    client = create_clickhouse_client()
    enricher = ContinentEnricher()

    consumer.subscribe([KAFKA_TOPIC])

    logger.info("QuakeStream Consumer started.")
    logger.info("Kafka topic: %s", KAFKA_TOPIC)
    logger.info(
        "ClickHouse destination: %s.%s",
        CLICKHOUSE_DATABASE,
        CLICKHOUSE_TABLE,
    )

    try:
        while running:
            message = consumer.poll(timeout=1.0)

            if message is None:
                continue

            if message.error():
                logger.error("Kafka error: %s", message.error())
                continue

            while running:
                try:
                    event_id = process_message(
                        message,
                        client,
                        enricher,
                    )

                    consumer.commit(
                        message=message,
                        asynchronous=False,
                    )

                    logger.info(
                        "Inserted event_id=%s partition=%s offset=%s",
                        event_id,
                        message.partition(),
                        message.offset(),
                    )
                    break

                except (ValueError, TypeError, KeyError, json.JSONDecodeError) as exc:
                    logger.error(
                        "Invalid message at offset %s: %s",
                        message.offset(),
                        exc,
                    )

                    # Skip invalid messages to avoid blocking the stream.
                    consumer.commit(
                        message=message,
                        asynchronous=False,
                    )
                    break

                except Exception:
                    logger.exception(
                        "Processing failed at offset %s. Retrying.",
                        message.offset(),
                    )
                    time.sleep(5)

    finally:
        consumer.close()
        client.close()
        logger.info("QuakeStream Consumer stopped.")


if __name__ == "__main__":
    run()
