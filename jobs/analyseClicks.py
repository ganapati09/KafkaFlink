
import json

from pyflink.common import WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.typeinfo import Types
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import KafkaOffsetsInitializer, KafkaSource
from pyflink.datastream.functions import KeyedProcessFunction
from pyflink.datastream.state import MapStateDescriptor

KAFKA_BOOTSTRAP_SERVERS = "kafka:29092"
ORDERS_TOPIC = "orders"


class ActiveViewersTopFive(KeyedProcessFunction):
    """Tracks each user's active title and emits the five largest title counts."""

    def open(self, runtime_context):
        self.active_title_by_user = runtime_context.get_map_state(
            MapStateDescriptor("active-title-by-user", Types.STRING(), Types.STRING())
        )
        self.active_viewers_by_title = runtime_context.get_map_state(
            MapStateDescriptor("active-viewers-by-title", Types.STRING(), Types.INT())
        )

    def _change_title_count(self, title, delta):
        count = (self.active_viewers_by_title.get(title) or 0) + delta
        if count <= 0:
            self.active_viewers_by_title.remove(title)
        else:
            self.active_viewers_by_title.put(title, count)

    def process_element(self, value, ctx):
        record = json.loads(value)
        user_id = str(record["user_id"])
        title = record["value"]
        action = record["action"]
        previous_title = self.active_title_by_user.get(user_id)

        if action == "startPlay":
            # Starting another title ends the user's previous active session.
            if previous_title and previous_title != title:
                self._change_title_count(previous_title, -1)

            if previous_title != title:
                self.active_title_by_user.put(user_id, title)
                self._change_title_count(title, 1)

        elif action == "pausePlay" and previous_title:
            # Ignore a pause for a user who is not currently watching anything.
            self.active_title_by_user.remove(user_id)
            self._change_title_count(previous_title, -1)

        else:
            return

        top_five = sorted(
            self.active_viewers_by_title.items(),
            key=lambda item: item[1],
            reverse=True,
        )[:5]

        yield json.dumps(
            {
                "event_time": record["timstamp"],
                "top_5_active_titles": [
                    {"title": title_name, "active_viewers": count}
                    for title_name, count in top_five
                ],
            }
        )


env = StreamExecutionEnvironment.get_execution_environment()
env.set_parallelism(6)

source = (
    KafkaSource.builder()
    .set_bootstrap_servers(KAFKA_BOOTSTRAP_SERVERS)
    .set_topics(ORDERS_TOPIC)
    .set_group_id("clickStreamAnalytics")
    .set_starting_offsets(KafkaOffsetsInitializer.earliest())
    .set_value_only_deserializer(SimpleStringSchema())
    .build()
)


raw_orders = env.from_source(
    source, WatermarkStrategy.no_watermarks(), "Kafka orders"
)

# A single key centralizes the counts, so every output is the current global top five.
top_five_active_titles = (
    raw_orders
    .key_by(lambda _: "global-active-viewers")
    .process(ActiveViewersTopFive(), output_type=Types.STRING())
)

# Prints JSON snapshots to the TaskManager log; these can later be sent to Elasticsearch.
top_five_active_titles.print()

env.execute("top-five-active-viewers")
