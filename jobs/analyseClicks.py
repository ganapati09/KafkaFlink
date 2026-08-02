
import json

from pyflink.common import WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.typeinfo import Types
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import KafkaOffsetsInitializer, KafkaSource
# Import Flink functions for keyed aggregation and task-local Elasticsearch writing.
from pyflink.datastream.functions import KeyedProcessFunction, MapFunction
from pyflink.datastream.state import MapStateDescriptor
from elasticsearch import Elasticsearch

KAFKA_BOOTSTRAP_SERVERS = "kafka:29092"
ORDERS_TOPIC = "orders"
ELASTICSEARCH_URL = "http://elasticsearch:9200"
METRICS_INDEX = "order_dashboard_metrics"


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


# Define a Flink map function that writes the current metric for each title to Elasticsearch.
class ElasticsearchMetricsWriter(MapFunction):
    # Create the Elasticsearch connection in each Flink task process.
    def open(self, runtime_context):
        # Connect to Elasticsearch through the Docker-network service address.
        self.elasticsearch = Elasticsearch(ELASTICSEARCH_URL)

    # Index every title in one top-five snapshot and pass the snapshot through unchanged.
    def map(self, value):
        # Decode the top-five snapshot string emitted by the stateful aggregation.
        snapshot = json.loads(value)
        # Process every title and active-viewer count in the current ranking.
        for title_metric in snapshot["top_5_active_titles"]:
            # Build one flat Elasticsearch document, which Kibana can aggregate by title.
            document = {
                # Save the event time as Elasticsearch's standard time field.
                "@timestamp": snapshot["event_time"].replace(" ", "T"),
                # Store the individual movie or series title.
                "title": title_metric["title"],
                # Store the current number of viewers watching that title.
                "active_viewers": title_metric["active_viewers"],
            }
            # Upsert by title so Elasticsearch always holds the latest count for that title.
            self.elasticsearch.index(
                # Write the document to the index dedicated to dashboard metrics.
                index=METRICS_INDEX,
                # Use the title as the stable document ID for the current-viewers dashboard.
                id=document["title"],
                # Send the flat metric document as the Elasticsearch document body.
                document=document,
            )
        # Return the original snapshot so the downstream print sink keeps this branch running.
        return value

    # Close the task-local Elasticsearch connection when Flink stops this function.
    def close(self):
        # Release the Elasticsearch client's HTTP resources.
        self.elasticsearch.close()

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

# Attach the Elasticsearch writer and retain the JSON snapshot for terminal logging.
elasticsearch_metrics = top_five_active_titles.map(
    # Write one current metric document per title in every top-five snapshot.
    ElasticsearchMetricsWriter(),
    # Declare that the writer returns the original JSON string.
    output_type=Types.STRING(),
)
# Name the Elasticsearch-writing operator in the Flink dashboard.
elasticsearch_metrics.name("Elasticsearch top-five metrics")
# Print the successfully indexed snapshots to the TaskManager log.
elasticsearch_metrics.print()

env.execute("top-five-active-viewers")
