import json
import os
import threading
from datetime import datetime, timezone

import pandas as pd
import streamlit as st
from kafka import KafkaConsumer
from dotenv import load_dotenv

load_dotenv()

BOOTSTRAP = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "kafka:9092"
)

TOPIC = os.getenv(
    "FEATURE_STORE_TOPIC",
    "feature-store"
)

if "features" not in st.session_state:
    st.session_state.features = {}

if "last_update" not in st.session_state:
    st.session_state.last_update = datetime.now(timezone.utc)


def consume():

    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP,
        auto_offset_reset="latest",
        value_deserializer=lambda x: json.loads(x.decode())
    )

    for message in consumer:

        data = message.value

        entity = data["entity_id"]

        if entity not in st.session_state.features:
            st.session_state.features[entity] = {}

        st.session_state.features[entity][
            data["feature_name"]
        ] = data

        st.session_state.last_update = datetime.now(
            timezone.utc
        )


threading.Thread(
    target=consume,
    daemon=True
).start()

st.title("Real-Time Feature Store Dashboard")

entity = st.text_input(
    "Enter User ID or Content ID"
)

if entity:

    if entity in st.session_state.features:

        rows = []

        for feature in st.session_state.features[entity].values():

            rows.append({
                "Feature": feature["feature_name"],
                "Value": feature["feature_value"],
                "Computed At": feature["computed_at"]
            })

        st.dataframe(
            pd.DataFrame(rows),
            use_container_width=True
        )

    else:
        st.warning("No features found.")

freshness = (
    datetime.now(timezone.utc)
    - st.session_state.last_update
).total_seconds()

st.metric(
    "Feature Freshness (seconds)",
    int(freshness)
)

st.metric(
    "Late Events Dropped",
    0
)

st.metric(
    "Current Watermark Lag",
    "30 sec"
)