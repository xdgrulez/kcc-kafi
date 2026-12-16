# Uptime: 47.431s, State size: 27075.55 KB, Source offsets: {'mgb.prod.app.kafka-cost-control.metrics-raw-telegraf-prod-tail': {0: 100000}, 'mgb.prod.app.kafka-cost-control.context-data': {0: 8174}}, Sink outputs: 1214 INFO:kafi.streams.streams:Committed {0: 100000} for source mgb.prod.app.kafka-cost-control.metrics-raw-telegraf-prod-tail.
# INFO:kafi.streams.streams:Committed {0: 8174} for source mgb.prod.app.kafka-cost-control.context-data.

# lokal ohne Speichermessung:
# Uptime: 12.468s, Source offsets: {'mgb.prod.app.kafka-cost-control.context-data': {0: 8174}, 'mgb.prod.app.kafka-cost-control.metrics-raw-telegraf-prod-tail': {0: 100000}}, Sink outputs: 1101 INFO:kafi.streams.streams:Committed {0: 8174} for source mgb.prod.app.kafka-cost-control.context-data.
# INFO:kafi.streams.streams:Committed {0: 100000} for source mgb.prod.app.kafka-cost-control.metrics-raw-telegraf-prod-tail.

# Uptime: 523.758s, Source offsets: {'mgb.prod.app.kafka-cost-control.context-data': {0: 8174}, 'mgb.prod.app.kafka-cost-control.metrics-raw-telegraf-prod-1M': {0: 1000000}}, Sink outputs: 11117 INFO:kafi.streams.streams:Committed {0: 8174} for source mgb.prod.app.kafka-cost-control.context-data.
# INFO:kafi.streams.streams:Committed {0: 1000000} for source mgb.prod.app.kafka-cost-control.metrics-raw-telegraf-prod-1M.
# State size bleibt stabil bei ca 44MB :)

CONTEXT_TOPIC = "mgb.prod.app.kafka-cost-control.context-data"
# METRIC_TOPIC = "mgb.prod.app.kafka-cost-control.metrics-raw-telegraf-prod-tail"
METRIC_TOPIC = "mgb.prod.app.kafka-cost-control.metrics-raw-telegraf-prod-1M"

OUTPUT_TOPIC = "agg"

#
import typing

class ContextContext(typing.NamedTuple):
    application: str
    psp_element: str = ""

class Context(typing.NamedTuple):
    entityType: str
    regex: str
    context: ContextContext
#

class MetricFields(typing.NamedTuple):
    gauge: float # kafka_topic_partition_count
    gauge_max: float # confluent_kafka_server_retained_bytes
    gauge_sum: float # confluent_kafka_server_request_bytes, confluent_kafka_server_response_bytes

class MetricTags(typing.NamedTuple):
    topic: str

class Metric(typing.NamedTuple):
    name: str
    timestamp: int
    fields: MetricFields
    tags: MetricTags

#

class Joined(typing.NamedTuple):
    context: Context
    #
    metric: Metric

class Agg(typing.NamedTuple):
    context: Context = Context(entityType="",
                               regex="",
                               context=ContextContext(application="",
                                                      psp_element="")),
    #
    gauge_max: float = 0
    gauge_sum: float = 0
    gauge: float = 0
    #
    timestamps: tuple[int, ...] = ()

class GroupedAgg(typing.NamedTuple):
    agg: Agg
    #
    key: str
    #
    window_end: int = None

# from kafi.streams.topologynode import TopologyNode as Tn
from kafi.streams.topologynode import default_pack_fun, default_unpack_fun
from kafi.streams.streams import Streams
import logging
logging.basicConfig(level=logging.INFO)

# TopologyNode
# def get_source(context_str):
#     return Tn.source(context_str)
# #
# def get_sink(window_tn, output_str):
#     return window_tn.sink(output_str)


# Kafka
# from kafi.kafka.cluster.cluster import Cluster
from kafi.fs.local.local import Local
#
# c = Cluster({"kafka": {"bootstrap.servers": "localhost:9092"}, "kafi": {"consume.timeout": 0.1, "consume.batch.size": 1000}})
c = Local("local")
c.consume_batch_size(1000)
#
c.retouch(OUTPUT_TOPIC)
#
def get_source(context_str):
    return Streams.source(c, context_str)
#
def get_sink(window_tn, output_str):
    return window_tn.sink(c, output_str)

# {
#     "id": "323b603d-5b5f-48d2-84fc-4e784e942289",
#     "entityType": "TOPIC",
#     "regex": "(.+)",
#     "context": [
#        {
#            "key": "application",
#            "value": "$1"
#        },
#        {
#            "key": "psp_element",
#            "value": "B109968_LAGO D&A | Team $1 - $1@mgb.ch |"
#        }
#    ]
#}

contexts_tn = (
    get_source(CONTEXT_TOPIC)
    .map(lambda d: Context(entityType=d["value"]["entityType"],
                           regex=d["value"]["regex"],
                           context=ContextContext(application=d["value"]["context"].get("application", ""),
                                                  psp_element=d["value"]["context"].get("psp_element", ""))),
         unpack_fun=default_unpack_fun, pack_fun=lambda t: t)
)

# {
#  "fields": {
#    "counter_diff": 12198
#  },
#  "name": "kafka_server_brokertopicmetrics_bytesout_total",
#  "tags": {
#    "env": "dev",
#    "pod_name": "poc-cluster-dual-role-2",
#    "topic": "kcc-test-aggregated"
#  },
#  "timestamp": 1746799800
# }

metrics_tn = (
    get_source(METRIC_TOPIC)
    .map(lambda d: Metric(name=d["value"]["name"],
                          timestamp=d["value"]["timestamp"],
                          fields=MetricFields(gauge=d["value"]["fields"].get("gauge", None),
                                              gauge_max=d["value"]["fields"].get("gauge_max", None),
                                              gauge_sum=d["value"]["fields"].get("gauge_sum", None)),
                          tags=MetricTags(topic=d["value"]["tags"].get("topic", ""))),
        unpack_fun=default_unpack_fun, pack_fun=lambda r: r)
)

size_int = 1000 * 60 * 60 * 1
allowed_lateness_int=1000 * 60 * 60 * 21

metrics_expiry_tn = (
    metrics_tn
    .filter(lambda t: t.name == "confluent_kafka_server_retained_bytes",
            unpack_fun=lambda t: t, pack_fun=lambda t: t)
    .expire_tumbling(ts_fun=lambda t: t.timestamp * 1000, size_int=size_int, allowed_lateness_int=allowed_lateness_int,
                     unpack_fun=lambda t: t, pack_fun=lambda t: t)
)

join_tn = (
    contexts_tn
   .join(metrics_expiry_tn,
         left_key_fun=lambda ct: ct.regex.replace("[.]", "."),
         right_key_fun=lambda mt: mt.tags.topic,
         project_fun=lambda ct, mt: Joined(context=ct,
                                           metric=mt),
         unpack_fun=lambda t: t, pack_fun=lambda t: t)
)

window_tn = (
    join_tn
    .group_by_agg_tumbling(ts_fun=lambda t: t.metric.timestamp * 1000,
                           key_fun=lambda t: (t.context.context.application or "") + "|" + t.metric.name,
                           size_int=size_int,
                           agg_fun=lambda agg_t, t:Agg(context=t.context,
                                                       gauge_max=max(agg_t.gauge_max, t.metric.fields.gauge_max) if t.metric.fields.gauge_max is not None else agg_t.gauge_max,
                                                       gauge_sum = agg_t.gauge_sum + t.metric.fields.gauge_sum if t.metric.fields.gauge_sum is not None else agg_t.gauge_sum,
                                                       gauge = agg_t.gauge + t.metric.fields.gauge if t.metric.fields.gauge is not None else agg_t.gauge),
                           agg_initial_any=Agg(),
                           project_fun=lambda key, agg: GroupedAgg(agg=agg,
                                                                   key=key),
                           trigger_project_fun=lambda t_end_ts_tuple: GroupedAgg(agg=t_end_ts_tuple[0].agg,
                                                                                 key=t_end_ts_tuple[0].key,
                                                                                 window_end=t_end_ts_tuple[1]),
                           unpack_fun=lambda t: t, pack_fun=lambda t: t)
    .map(lambda t: {"value": {"key": t.key,
                              "context": {"entityType": t.agg.context.entityType,
                                          "regex": t.agg.context.regex,
                                          "context": {"application": t.agg.context.context.application,
                                                      "psp_element": t.agg.context.context.psp_element}},
                              "metric": {"gauge_max": t.agg.gauge_max,
                                         "gauge_sum": t.agg.gauge_sum,
                                         "gauge": t.agg.gauge
                                         },
                              }},
                              unpack_fun=lambda t: t, pack_fun=default_pack_fun)
)

sink_tn = get_sink(window_tn, OUTPUT_TOPIC)

# TopologyNode
# tn = Tn.build(sink_tn)

# Kafka
tn = Streams.build(sink_tn)
Streams.streams(tn, progress=True, progress_state=True)
