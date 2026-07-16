from pyflink.datastream.connectors.kafka import KafkaSink
from pyflink.datastream.connectors.kafka import KafkaRecordSerializationSchema

from pyflink.common.serialization import SimpleStringSchema


def feature_sink(bootstrap, topic):

    return (

        KafkaSink

        .builder()

        .set_bootstrap_servers(
            bootstrap
        )

        .set_record_serializer(

            KafkaRecordSerializationSchema

            .builder()

            .set_topic(
                topic
            )

            .set_value_serialization_schema(
                SimpleStringSchema()
            )

            .build()

        )

        .build()

    )