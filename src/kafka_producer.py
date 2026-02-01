"""
Kafka producer that streams CSV sensor data to a Kafka topic.
Each line is converted to JSON and sent as the message value.
"""
import csv
import json
import time
from typing import Iterable

from kafka import KafkaProducer


def iter_rows(csv_path: str) -> Iterable[dict]:
    with open(csv_path, "r", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        for row in reader:
            yield row


def main() -> None:
    kafka_bootstrap = "kafka:9092"
    topic = "sensor-temperatures"
    csv_path = "/opt/spark/data/producer/sensors.csv"

    producer = KafkaProducer(
        bootstrap_servers=kafka_bootstrap,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    for row in iter_rows(csv_path):
        producer.send(topic, row)
        producer.flush()
        time.sleep(1)

    producer.close()


if __name__ == "__main__":
    main()
