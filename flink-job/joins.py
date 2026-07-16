import json
from datetime import datetime

from pyflink.datastream.functions import KeyedProcessFunction
from pyflink.datastream.state import MapStateDescriptor


class CategoryAffinityProcess(KeyedProcessFunction):

    def open(self, runtime_context):

        self.category_counts = runtime_context.get_map_state(
            MapStateDescriptor(
                "category_counts",
                str,
                int
            )
        )

    def process_element(self, value, ctx):

        category = value.get("category", "unknown")

        count = 0

        if self.category_counts.contains(category):
            count = self.category_counts.get(category)

        count += 1

        self.category_counts.put(category, count)

        yield json.dumps({
            "entity_id": value["user_id"],
            "feature_name": f"category_affinity_{category}",
            "feature_value": count,
            "computed_at": datetime.utcnow().isoformat() + "Z"
        })