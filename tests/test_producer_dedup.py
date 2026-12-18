from src.producer import usgs_producer as app


class FakeMessage:
    def topic(self):
        return "earthquakes.raw"

    def partition(self):
        return 0

    def offset(self):
        return 1


class FakeProducer:
    def __init__(self):
        self.messages = []

    def produce(self, topic, key, value, callback):
        self.messages.append({
            "topic": topic,
            "key": key,
            "value": value,
            "callback": callback,
        })

    def poll(self, timeout):
        pass

    def deliver(self, index, error=None):
        self.messages[index]["callback"](error, FakeMessage())


def check(description, condition):
    result = "PASS" if condition else "FAIL"
    print(f"{result}: {description}")
    return condition


def main():
    app.latest_delivered_versions.clear()
    app.pending_versions.clear()

    producer = FakeProducer()
    event_id = "test-event-001"

    def event(version):
        return {
            "event_id": event_id,
            "updated_time": version,
        }

    results = []

    # 1. First version should be accepted
    results.append(check(
        "New event accepted",
        app.publish_event(producer, event(100))
    ))

    # 2. Same pending version should be rejected
    results.append(check(
        "Duplicate pending version rejected",
        not app.publish_event(producer, event(100))
    ))

    # 3. Newer version should be accepted
    results.append(check(
        "Newer version accepted",
        app.publish_event(producer, event(200))
    ))

    # 4. Older version should be rejected while newer is pending
    results.append(check(
        "Older version rejected",
        not app.publish_event(producer, event(150))
    ))

    # 5. Deliver newer version first
    producer.deliver(1)

    # 6. Deliver older version afterward
    producer.deliver(0)

    results.append(check(
        "Out-of-order callback preserves latest version",
        app.latest_delivered_versions[event_id] == 200
    ))

    # 7. Older version remains rejected
    results.append(check(
        "Previously delivered older version rejected",
        not app.publish_event(producer, event(150))
    ))

    # 8. A newer version should be accepted
    results.append(check(
        "Next newer version accepted",
        app.publish_event(producer, event(300))
    ))

    # 9. Failed delivery should allow retry
    results.append(check(
        "Failed version initially accepted",
        app.publish_event(producer, event(400))
    ))

    producer.deliver(3, error=Exception("Simulated Kafka failure"))

    results.append(check(
        "Failed version can be retried",
        app.publish_event(producer, event(400))
    ))

    print(f"\nResults: {sum(results)}/{len(results)} passed")


if __name__ == "__main__":
    main()
