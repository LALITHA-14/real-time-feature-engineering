import json
import os

from pyflink.common import Types
from pyflink.common.time import Duration
from pyflink.common.watermark_strategy import WatermarkStrategy

from pyflink.datastream import StreamExecutionEnvironment

from pyflink.datastream.connectors.kafka import (
    KafkaSource,
    KafkaSink,
    KafkaOffsetsInitializer,
    KafkaRecordSerializationSchema
)

from pyflink.common.serialization import SimpleStringSchema

from windows import UserFeatureProcess
from windows import ContentFeatureProcess
from joins import CategoryAffinityProcess

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")

USER_TOPIC = "user-events"
FEATURE_TOPIC = "feature-store"

env = StreamExecutionEnvironment.get_execution_environment()

env.set_parallelism(1)



source = (
    KafkaSource.builder()
    .set_bootstrap_servers(BOOTSTRAP)
    .set_topics(USER_TOPIC)
    .set_group_id("flink-group")
    .set_starting_offsets(KafkaOffsetsInitializer.latest())
    .set_value_only_deserializer(SimpleStringSchema())
    .build()
)

watermark = (
    WatermarkStrategy
    .for_bounded_out_of_orderness(Duration.of_seconds(30))
    .with_timestamp_assigner(
        lambda event, ts: int(
            json.loads(event)["timestamp"]
            .replace("-", "")
            .replace(":", "")
            .replace("T", "")
            .replace("Z", "")[:14]
        )
    )
)

stream = env.from_source(
    source,
    watermark,
    "Kafka Source"
)

events = stream.map(
    lambda x: json.loads(x),
    output_type=Types.MAP(
        Types.STRING(),
        Types.STRING()
    )
)

user_stream = (
    events
    .key_by(lambda x: x["user_id"])
    .process(UserFeatureProcess())
)

content_stream = (
    events
    .key_by(lambda x: x["content_id"])
    .process(ContentFeatureProcess())
)

category_stream = (
    events
    .key_by(lambda x: x["user_id"])
    .process(CategoryAffinityProcess())
)

result = (
    user_stream
    .union(content_stream)
    .union(category_stream)
)

sink = (
    KafkaSink.builder()
    .set_bootstrap_servers(BOOTSTRAP)
    .set_record_serializer(
        KafkaRecordSerializationSchema.builder()
        .set_topic(FEATURE_TOPIC)
        .set_value_serialization_schema(SimpleStringSchema())
        .build()
    )
    .build()
)

result.sink_to(sink)

env.execute("Real Time Feature Engineering")