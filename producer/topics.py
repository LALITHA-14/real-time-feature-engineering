import os
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError
from dotenv import load_dotenv

load_dotenv()

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")


def create_topics():

    admin = KafkaAdminClient(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        client_id="producer-admin"
    )

    topics = [

        NewTopic(
            name="user-events",
            num_partitions=3,
            replication_factor=1
        ),

        NewTopic(
            name="content-metadata",
            num_partitions=1,
            replication_factor=1,
            topic_configs={
                "cleanup.policy": "compact"
            }
        ),

        NewTopic(
            name="feature-store",
            num_partitions=1,
            replication_factor=1,
            topic_configs={
                "cleanup.policy": "compact"
            }
        )

    ]

    try:
        admin.create_topics(new_topics=topics, validate_only=False)
        print("Kafka Topics Created")

    except TopicAlreadyExistsError:
        print("Topics already exist")

    except Exception as e:
        print(e)

    admin.close()