import json
from datetime import datetime

from pyflink.datastream.functions import KeyedProcessFunction
from pyflink.datastream.state import ValueStateDescriptor


class UserFeatureProcess(KeyedProcessFunction):

    def open(self, runtime_context):

        self.total_events = runtime_context.get_state(
            ValueStateDescriptor(
                "total_events",
                int
            )
        )

        self.click_events = runtime_context.get_state(
            ValueStateDescriptor(
                "click_events",
                int
            )
        )

        self.total_dwell = runtime_context.get_state(
            ValueStateDescriptor(
                "total_dwell",
                int
            )
        )

    def process_element(self, value, ctx):

        total = self.total_events.value()
        clicks = self.click_events.value()
        dwell = self.total_dwell.value()

        if total is None:
            total = 0

        if clicks is None:
            clicks = 0

        if dwell is None:
            dwell = 0

        total += 1

        if value["event_type"] == "click":
            clicks += 1

        dwell += int(value["dwell_time_ms"])

        self.total_events.update(total)
        self.click_events.update(clicks)
        self.total_dwell.update(dwell)

        click_rate = 0

        if total > 0:
            click_rate = round(clicks / total, 4)

        avg_dwell = round(dwell / total, 2)

        computed = datetime.utcnow().isoformat() + "Z"

        yield json.dumps({

            "entity_id": value["user_id"],
            "feature_name": "click_rate",
            "feature_value": click_rate,
            "computed_at": computed

        })

        yield json.dumps({

            "entity_id": value["user_id"],
            "feature_name": "avg_dwell_time",
            "feature_value": avg_dwell,
            "computed_at": computed

        })


class ContentFeatureProcess(KeyedProcessFunction):

    def open(self, runtime_context):

        self.views = runtime_context.get_state(
            ValueStateDescriptor(
                "views",
                int
            )
        )

        self.likes = runtime_context.get_state(
            ValueStateDescriptor(
                "likes",
                int
            )
        )

        self.shares = runtime_context.get_state(
            ValueStateDescriptor(
                "shares",
                int
            )
        )

    def process_element(self, value, ctx):

        views = self.views.value()
        likes = self.likes.value()
        shares = self.shares.value()

        if views is None:
            views = 0

        if likes is None:
            likes = 0

        if shares is None:
            shares = 0

        event = value["event_type"]

        if event == "view":
            views += 1

        elif event == "like":
            likes += 1

        elif event == "share":
            shares += 1

        self.views.update(views)
        self.likes.update(likes)
        self.shares.update(shares)

        engagement = 0

        if views > 0:
            engagement = round(
                (likes + shares) / views,
                4
            )

        yield json.dumps({

            "entity_id": value["content_id"],
            "feature_name": "engagement_rate",
            "feature_value": engagement,
            "computed_at": datetime.utcnow().isoformat() + "Z"

        })