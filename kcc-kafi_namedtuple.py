# Uptime: 28.873s, Source offsets: {'mgb.prod.app.kafka-cost-control.metrics-raw-telegraf-prod-tail': {0: 100000}, 'mgb.prod.app.kafka-cost-control.context-data': {0: 8174}}, Sink outputs: 1217 INFO:kafi.streams.streams:Committed {0: 100000} for source mgb.prod.app.kafka-cost-control.metrics-raw-telegraf-prod-tail.
# INFO:kafi.streams.streams:Committed {0: 8174} for source mgb.prod.app.kafka-cost-control.context-data.

# ohne Listen
# Uptime: 22.754s, Source offsets: {'mgb.prod.app.kafka-cost-control.metrics-raw-telegraf-prod-tail': {0: 100000}, 'mgb.prod.app.kafka-cost-control.context-data': {0: 8174}}, Sink outputs: 1112 INFO:kafi.streams.streams:Committed {0: 100000} for source mgb.prod.app.kafka-cost-control.metrics-raw-telegraf-prod-tail.
# INFO:kafi.streams.streams:Committed {0: 8174} for source mgb.prod.app.kafka-cost-control.context-data.

CONTEXT_TOPIC = "mgb.prod.app.kafka-cost-control.context-data"
METRIC_TOPIC = "mgb.prod.app.kafka-cost-control.metrics-raw-telegraf-prod-tail"

OUTPUT_TOPIC = "agg"

#
import typing

class ContextContext(typing.NamedTuple):
    application: str
    cluster_id: str = ""
    pretty_cluster_name: str = ""
    psp_element: str = ""
    stage: str = ""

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
    env: str
    host: str
    kafka_id: str
    kafka_name: str
    source: str
    topic: str
    url: str
    principal_id: str
    principal_name: str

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
                                                      cluster_id="",
                                                      pretty_cluster_name="",
                                                      psp_element="",
                                                      stage="")),
    #
    gauge_max: float = 0
    gauge_maxes: tuple[float, ...] = ()
    gauge_sum: float = 0
    gauge_sums: tuple[float, ...] = ()
    gauge: float = 0
    gauges: tuple[float, ...] = ()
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
from kafi.kafka.cluster.cluster import Cluster
# from kafi.fs.local.local import Local
#
c = Cluster({"kafka": {"bootstrap.servers": "localhost:9092"}, "kafi": {"consume.timeout": 0.1, "consume.batch.size": 1000}})
# c = Local("local")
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
                                                  cluster_id=d["value"]["context"].get("cluster_id", ""),
                                                  pretty_cluster_name=d["value"]["context"].get("pretty_cluster_name", ""),
                                                  psp_element=d["value"]["context"].get("psp_element", ""),
                                                  stage=d["value"]["context"].get("stage", ""))),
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
                          tags=MetricTags(env=d["value"]["tags"].get("env", ""),
                                          host=d["value"]["tags"].get("host", ""),
                                          kafka_id=d["value"]["tags"].get("kafka_id", ""),
                                          kafka_name=d["value"]["tags"].get("kafka_name", ""),
                                          source=d["value"]["tags"].get("source", ""),
                                          topic=d["value"]["tags"].get("topic", ""),
                                          url=d["value"]["tags"].get("url", ""),
                                          principal_id=d["value"]["tags"].get("principal_id", ""),
                                          principal_name=d["value"]["tags"].get("principal_name", ""))),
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

def agg_fun(agg_t, t):
    agg_t1 = Agg(context=Context(entityType=t.context.entityType,
                                 regex=t.context.regex,
                                 context=ContextContext(application=t.context.context.application,
                                                        cluster_id=t.context.context.cluster_id,
                                                        pretty_cluster_name=t.context.context.pretty_cluster_name,
                                                        psp_element=t.context.context.psp_element,
                                                        stage=t.context.context.stage)),
                 gauge_max=max(agg_t.gauge_max, t.metric.fields.gauge_max) if t.metric.fields.gauge_max is not None else agg_t.gauge_max,
                 gauge_maxes = tuple(list(agg_t.gauge_maxes) + [t.metric.fields.gauge_max]) if t.metric.fields.gauge_max is not None else agg_t.gauge_maxes,
                 gauge_sum = agg_t.gauge_sum + t.metric.fields.gauge_sum if t.metric.fields.gauge_sum is not None else agg_t.gauge_sum,
                 gauge_sums = tuple(list(agg_t.gauge_sums) + [t.metric.fields.gauge_sum]) if t.metric.fields.gauge_sum is not None else agg_t.gauge_sums,
                 gauge = agg_t.gauge + t.metric.fields.gauge if t.metric.fields.gauge is not None else agg_t.gauge,
                 #
                 timestamps = tuple(list(agg_t.timestamps) + [t.metric.timestamp])
            )
    return agg_t1

window_tn = (
    join_tn
    .group_by_agg_tumbling(ts_fun=lambda t: t.metric.timestamp * 1000,
                           key_fun=lambda t: (t.context.context.application or "") + "|" + t.metric.name,
                           size_int=size_int,
                           agg_fun=agg_fun,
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
                                                      "cluster_id": t.agg.context.context.cluster_id,
                                                      "pretty_cluster_name": t.agg.context.context.pretty_cluster_name,
                                                      "psp_element": t.agg.context.context.psp_element,
                                                      "stage": t.agg.context.context.stage}},
                              "metric": {"gauge_max": t.agg.gauge_max,
                                         "gauge_maxes": t.agg.gauge_maxes,
                                         "gauge_sum": t.agg.gauge_sum,
                                         "gauge_sums": t.agg.gauge_sums,
                                         "gauge": t.agg.gauge,
                                         "gauges": t.agg.gauges,
                                         "timestamps": t.agg.timestamps
                                         },
                              }},
                              unpack_fun=lambda t: t, pack_fun=default_pack_fun)
)

sink_tn = get_sink(window_tn, OUTPUT_TOPIC)

# TopologyNode
# tn = Tn.build(sink_tn)

# Kafka
tn = Streams.build(sink_tn)
Streams.streams(tn, progress=True)
