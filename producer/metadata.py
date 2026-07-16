import json
import os

from kafka import KafkaProducer
from dotenv import load_dotenv

load_dotenv()

BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "kafka:9092"
)

TOPIC = os.getenv(
    "CONTENT_METADATA_TOPIC",
    "content-metadata"
)

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    value_serializer=lambda x: json.dumps(x).encode("utf-8"),
    key_serializer=lambda x: x.encode("utf-8")
)


def publish_metadata():

    with open("metadata.json") as f:
        metadata = json.load(f)

    for item in metadata:

        producer.send(
            TOPIC,
            key=item["content_id"],
            value=item
        )

        print("Published metadata:", item["content_id"])

    producer.flush()