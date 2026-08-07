import json
from pyflink.common import WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.typeinfo import Types
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import KafkaOffsetsInitializer, KafkaSource
from pyflink.datastream.functions import KeyedProcessFunction, MapFunction
from pyflink.datastream.state import MapStateDescriptor, ValueStateDescriptor
from elasticsearch import Elasticsearch

KAFKA_BOOTSTRAP_SERVERS = "kafka:29092"
CLICK_TOPIC_NAME = 'clicks'
IMPRESSION_TOPIC_NAME = 'impressions'
class RunProgram():
    def __init__(self):
        pass

    def click_data(self, env, click_source):     
        events = env.from_source(
            click_source, WatermarkStrategy.no_watermarks(), "ad clicks"
        )

        raw_clicks = events.map(json.loads)

        clicks = raw_clicks.filter(
            lambda click: click.get('event_type') == 'click'
        )

        count_clicks = clicks.key_by(
            lambda click: click['ad_id']
        ).process(
            CountTotalClick()
        )

        count_clicks.print()

    def impression_data(self, env, impression_source):
        events = env.from_source(
            impression_source, WatermarkStrategy.no_watermarks(), "ad clicks"
        )

        raw_imp = events.map(json.loads)

        key_by_imp = raw_imp.key_by(
            lambda imp: imp['ad_id']
        ).process(
            CountTotalImpressions()
        )

        key_by_imp.print()

class CountTotalClick(KeyedProcessFunction):
    def open(self, runtime_context):
        self.total_clicks = runtime_context.get_state(
            ValueStateDescriptor('total_clicks', Types.LONG())
        )
    
    def process_element(self, value, ctx):
        current = self.total_clicks.value() or 0

        updated =  current + 1

        self.total_clicks.update(updated)

        yield {
            "ad_id" : value['ad_id'],
            "total_clicks" : updated
        }

class CountTotalImpressions(KeyedProcessFunction):
    def open(self, runtime_context):
        self.total_impressions = runtime_context.get_state(
            ValueStateDescriptor('total-impressions', Types.LONG())
        )

    def process_element(self, value, ctx):
        current = self.total_impressions.value or 0

        updated = current + 1

        self.total_impressions.update(updated)

        yield {
            'ad_id': value['ad_id'],
            'total_impressions': updated
        }
    
env = StreamExecutionEnvironment.get_execution_environment()
env.set_parallelism(6)
obj = RunProgram()

click_source = (
    KafkaSource.builder()
    .set_bootstrap_servers(KAFKA_BOOTSTRAP_SERVERS)
    .set_topics(CLICK_TOPIC_NAME)
    .set_group_id("CLICKS")
    .set_starting_offsets(KafkaOffsetsInitializer.earliest())
    .set_value_only_deserializer(SimpleStringSchema())
    .build()
)

impression_source =  (
    KafkaSource.builder()
    .set_bootstrap_servers(KAFKA_BOOTSTRAP_SERVERS)
    .set_topics(IMPRESSION_TOPIC_NAME)
    .set_group_id("IMPRESSIONS")
    .set_starting_offsets(KafkaOffsetsInitializer.earliest())
    .set_value_only_deserializer(SimpleStringSchema())
    .build()
)


obj.click_data(env, click_source)
obj.impression_data(env, impression_source)
env.execute()