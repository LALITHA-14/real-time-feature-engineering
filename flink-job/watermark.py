import json

from pyflink.common.time import Duration
from pyflink.common.watermark_strategy import WatermarkStrategy

from datetime import datetime


def timestamp_assigner(event, timestamp):

    data = json.loads(event)

    ts = data["timestamp"]

    dt = datetime.fromisoformat(
        ts.replace("Z", "")
    )

    return int(dt.timestamp() * 1000)


watermark_strategy = (

    WatermarkStrategy

    .for_bounded_out_of_orderness(
        Duration.of_seconds(30)
    )

    .with_timestamp_assigner(
        timestamp_assigner
    )

)