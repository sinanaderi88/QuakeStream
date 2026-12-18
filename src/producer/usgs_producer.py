import json
import logging
import os
import signal
import time
from datetime import datetime, timezone
from functools import partial

import requests
from confluent_kafka import Producer


USGS_FEED_URL = (
    "https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/all_hour.geojson"
)

KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"
)
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "earthquakes.raw")

POLL_INTERVAL_SECONDS = 60
REQUEST_TIMEOUT_SECONDS = 30

running = True

# Latest successfully delivered version for each event
latest_delivered_versions = {}

# Versions currently waiting for Kafka delivery confirmation
pending_versions = {}


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler("logs/producer.log"),
    ],
)

logger = logging.getLogger(__name__)


def handle_shutdown(signum, frame):
    global running
    logger.info("Shutdown signal received.")
    running = False


signal.signal(signal.SIGINT, handle_shutdown)
signal.signal(signal.SIGTERM, handle_shutdown)


def create_kafka_producer():
    config = {
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "client.id": "quakestream-usgs-producer",
        "acks": "all",
        "enable.idempotence": True,
    }

    return Producer(config)


def fetch_earthquake_events():
    headers = {
        "User-Agent": "QuakeStream-Portfolio/1.0"
    }

    response = requests.get(
        USGS_FEED_URL,
        headers=headers,
        timeout=REQUEST_TIMEOUT_SECONDS,
    )

    response.raise_for_status()

    payload = response.json()
    features = payload.get("features", [])

    logger.info("Fetched %d events from USGS.", len(features))

    return features


def normalize_event(feature):
    properties = feature.get("properties") or {}
    geometry = feature.get("geometry") or {}

    event_id = feature.get("id")
    coordinates = geometry.get("coordinates")
    updated_time = properties.get("updated")

    if not event_id:
        raise ValueError("Event ID is missing.")

    if (
        isinstance(updated_time, bool)
        or not isinstance(updated_time, (int, float))
    ):
        raise ValueError(
            f"Invalid updated_time for event {event_id}."
        )

    updated_time = int(updated_time)

    if not isinstance(coordinates, list) or len(coordinates) < 3:
        raise ValueError(f"Invalid coordinates for event {event_id}.")

    longitude, latitude, depth = coordinates[:3]

    if longitude is None or latitude is None or depth is None:
        raise ValueError(f"Null coordinates for event {event_id}.")

    event = {
        "event_id": event_id,
        "magnitude": properties.get("mag"),
        "place": properties.get("place"),
        "event_time": properties.get("time"),
        "updated_time": updated_time,
        "longitude": longitude,
        "latitude": latitude,
        "depth_km": depth,
        "event_url": properties.get("url"),
        "status": properties.get("status"),
        "event_type": properties.get("type"),
        "source": "USGS",
        "ingested_at": datetime.now(timezone.utc).isoformat(),
    }

    return event


def delivery_report(err, message, event_id, version):
    versions = pending_versions.get(event_id)

    if versions is not None:
        versions.discard(version)

        if not versions:
            pending_versions.pop(event_id, None)

    if err is not None:
        logger.error(
            "Delivery failed for event_id=%s version=%s: %s",
            event_id,
            version,
            err,
        )
        return

    previous_version = latest_delivered_versions.get(event_id, -1)

    latest_delivered_versions[event_id] = max(
        previous_version,
        version,
    )

    logger.info(
        "Delivered event_id=%s version=%s to %s [%s] at offset %s",
        event_id,
        version,
        message.topic(),
        message.partition(),
        message.offset(),
    )


def publish_event(producer, event):
    event_id = event["event_id"]
    version = event["updated_time"]

    delivered_version = latest_delivered_versions.get(event_id, -1)
    pending = pending_versions.get(event_id, set())

    highest_pending_version = max(pending, default=-1)

    highest_known_version = max(
        delivered_version,
        highest_pending_version,
    )

    if version <= highest_known_version:
        return False

    pending_versions.setdefault(event_id, set()).add(version)

    callback = partial(
        delivery_report,
        event_id=event_id,
        version=version,
    )

    try:
        producer.produce(
            topic=KAFKA_TOPIC,
            key=event_id.encode("utf-8"),
            value=json.dumps(event).encode("utf-8"),
            callback=callback,
        )

        producer.poll(0)
        return True

    except BufferError:
        pending_versions[event_id].discard(version)

        if not pending_versions[event_id]:
            pending_versions.pop(event_id, None)

        logger.warning(
            "Kafka producer queue is full. Event: %s",
            event_id,
        )
        return False

    except Exception:
        pending_versions[event_id].discard(version)

        if not pending_versions[event_id]:
            pending_versions.pop(event_id, None)

        logger.exception(
            "Failed to queue event_id=%s version=%s",
            event_id,
            version,
        )
        return False


def run():
    producer = create_kafka_producer()

    logger.info("QuakeStream Producer started.")
    logger.info("Kafka broker: %s", KAFKA_BOOTSTRAP_SERVERS)
    logger.info("Kafka topic: %s", KAFKA_TOPIC)

    try:
        while running:
            try:
                features = fetch_earthquake_events()

                queued_events = 0
                invalid_events = 0
                duplicate_events = 0

                for feature in features:
                    try:
                        event = normalize_event(feature)

                        if publish_event(producer, event):
                            queued_events += 1
                        else:
                            duplicate_events += 1

                    except (ValueError, TypeError, KeyError) as exc:
                        invalid_events += 1
                        logger.warning("Invalid event skipped: %s", exc)

                remaining = producer.flush(timeout=30)

                if remaining:
                    logger.warning(
                        "%d message(s) remain undelivered.",
                        remaining,
                    )

                logger.info(
                    "Poll completed: queued=%d duplicates=%d invalid=%d",
                    queued_events,
                    duplicate_events,
                    invalid_events,
                )

            except requests.RequestException:
                logger.exception("USGS request failed.")

            except (ValueError, json.JSONDecodeError):
                logger.exception("Invalid response received from USGS.")

            if running:
                time.sleep(POLL_INTERVAL_SECONDS)

    finally:
        producer.flush()
        logger.info("QuakeStream Producer stopped.")


if __name__ == "__main__":
    run()
