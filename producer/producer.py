import json
import os
import random
import time

from datetime import datetime
from datetime import timedelta
from kafka import KafkaProducer
from dotenv import load_dotenv

from topics import create_topics
from metadata import publish_metadata

load_dotenv()

BOOTSTRAP = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "kafka:9092"
)

TOPIC = os.getenv(
    "USER_EVENTS_TOPIC",
    "user-events"
)

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP,
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

users = [
    "user_1",
    "user_2",
    "user_3",
    "user_4",
    "user_5"
]

contents = [
    "content_1",
    "content_2",
    "content_3",
    "content_4",
    "content_5"
]

event_types = [
    "view",
    "click",
    "like",
    "share"
]


def random_event():

    now = datetime.utcnow()

    if random.randint(1, 100) <= 5:

        now = now - timedelta(
            seconds=random.randint(35, 90)
        )

    event = {

        "user_id":
            random.choice(users),

        "content_id":
            random.choice(contents),

        "event_type":
            random.choice(event_types),

        "dwell_time_ms":
            random.randint(500, 10000),

        "timestamp":
            now.isoformat() + "Z"

    }

    return event


def main():

    create_topics()

    publish_metadata()

    print("Producer Started")

    while True:

        event = random_event()

        producer.send(
            TOPIC,
            event
        )

        producer.flush()

        print(event)

        time.sleep(1)


if __name__ == "__main__":
    main()