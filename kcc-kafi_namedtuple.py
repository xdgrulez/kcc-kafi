CONTEXT_TOPIC = "mgb.prod.app.kafka-cost-control.context-data"
METRIC_TOPIC = "mgb.prod.app.kafka-cost-control.metrics-raw-telegraf-prod-tail"

OUTPUT_TOPIC = "agg"

#
import copy, re, typing

class Context(typing.NamedTuple):
    entityType: str
    regex: str
    context_application: str
    context_cluster_id: str = None
    context_pretty_cluster_name: str = None
    context_psp_element: str = None
    context_stage: str = None

class Metric(typing.NamedTuple):
    name: str
    timestamp: float
    fields_gauge: float
    fields_gauge_max: float
    fields_gauge_sum: float
    tags_env: str
    tags_host: str
    tags_kafka_id: str
    tags_kafka_name: str
    tags_source: str
    tags_topic: str
    tags_url: str
    tags_principal_id: str
    tags_principal_name: str

class Agg(typing.NamedTuple):
    entityType: str = None
    regex: str = None
    context_application: str = None
    context_cluster_id: str = None
    context_pretty_cluster_name: str = None
    context_psp_element: str = None
    context_stage: str = None
    #
    agg_fields_gauge_max: float = 0
    agg_fields_gauge_sum: float = 0
    agg_fields_gauge_maxes: float = []
    agg_fields_gauge_sums: float = []
    #
    timestamps = []

class GroupedAgg(Agg):
    key: str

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
def unp(x):
    return default_unpack_fun(x)

def p(x):
    return x

contexts_tn = (
    get_source(CONTEXT_TOPIC)
    .map(lambda d: Context(entityType=d["value"]["entityType"],
                           context_application=d["value"].get("context_application", "unknown"),
                           regex=d["value"]["regex"]),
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
                          fields_gauge=d["value"].get("fields_gauge", None),
                          fields_gauge_max=d["value"].get("fields_gauge_max", None),
                          fields_gauge_sum=d["value"].get("fields_gauge_sum", None),
                          tags_env=d["value"].get("tags_env", None),
                          tags_host=d["value"].get("tags_host", None),
                          tags_kafka_id=d["value"].get("tags_kafka_id", None),
                          tags_kafka_name=d["value"].get("tags_kafka_name", None),
                          tags_source=d["value"].get("tags_source", None),
                          tags_topic=d["value"].get("tags_topic", None),
                          tags_url=d["value"].get("tags_url", None),
                          tags_principal_id=d["value"].get("tags_principal_id", None),
                          tags_principal_name=d["value"].get("tags_principal_name", None)),
        unpack_fun=unp, pack_fun=p)
        # unpack_fun=default_unpack_fun, pack_fun=lambda r: r)
)

def ts_fun(t):
    return t.timestamp * 1000
size_int = 1000 * 60 * 60 * 1
allowed_lateness_int=1000 * 60 * 60 * 21

metrics_expiry_tn = (
    metrics_tn
    .filter(lambda t: t.name == "confluent_kafka_server_retained_bytes",
            unpack_fun=lambda t: t, pack_fun=lambda t: t)
    .expire_tumbling(ts_fun=ts_fun, size_int=size_int, allowed_lateness_int=allowed_lateness_int,
                     unpack_fun=lambda t: t, pack_fun=lambda t: t)
)

join_tn = (
    contexts_tn
   .join(metrics_expiry_tn,
         left_key_fun=lambda ct: ct.regex.replace("[.]", "."),
         right_key_fun=lambda mt: mt.tags_topic,
         project_fun=lambda ct, mt: typing.Combined(**(ct._asdict() | mt._asdict())),
         unpack_fun=lambda t: t, pack_fun=lambda t: t)
)

def agg_fun(agg_t, t):
    agg_t1 = Agg(agg_t)
    #
    agg_t1.entityType = t.entityType
    agg_t1.regex = t.regex
    agg_t1.context_application = t.context_application
    agg_t1.context_cluster_id = t.context_cluster_id
    agg_t1.context_pretty_cluster_name = t.context_pretty_cluster_name
    agg_t1.context_psp_element = t.context_psp_element
    agg_t1.context_stage = t.context_stage
    #
    if t.fields_gauge is not None:
        agg_t1.agg_fields_gauge = t.fields_gauge
    #
    if t.fields_gauge_max is not None:
        agg_t1.agg_fields_gauge_max = max(agg_t1.agg_fields_gauge_max, t.fields_gauge_max)
        agg_t1.agg_fields_gauge_maxes += [t.fields_gauge_max]
    #
    if t.fields_gauge_sum is not None:
        agg_t1.agg_fields_gauge_sum += t.fields_gauge_sum
        agg_t1.agg_fields_gauge_sums += [t.fields_gauge_sum]
    #
    agg_t1.timestamps += [t.timestamp]
    #
    return agg_t1

window_tn = (
    join_tn
    .group_by_agg_tumbling(ts_fun=ts_fun,
                           key_fun=lambda t: t.context_application if t.context_application is not None else "unknown" + "|" + t.name,
                           size_int=size_int,
                           agg_fun=agg_fun,
                           agg_initial_any=Agg(),
                           project_fun=lambda key, agg: GroupedAgg(key = key,
                                                                   entityType = agg.entityType,
                                                                   regex = agg.regex,
                                                                   context_application = agg.context_application,
                                                                   context_cluster_id = agg.context_cluster_id,
                                                                   context_pretty_cluster_name = agg.context_pretty_cluster_name,
                                                                   context_psp_element = agg.context_psp_element,
                                                                   context_stage = agg.context_stage,
                                                                   #
                                                                   agg_fields_gauge_max = agg.agg_fields_gauge_max,
                                                                   agg_fields_gauge_sum = agg.agg_fields_gauge_sum,
                                                                   agg_fields_gauge_maxes = agg.agg_fields_gauge_maxes,
                                                                   agg_fields_gauge_sums = agg.agg_fields_gauge_sums
                                                                   ),
                                                                   unpack_fun=lambda t: t, pack_fun=lambda t: t)
    .map(lambda t: {"value": {"key": t.key,
                              "context": {"entityType": t.entityType,
                                          "regex": t.regex,
                                          "context_application": t.context_application,
                                          "context_cluster_id": t.context_cluster_id,
                                          "context_pretty_cluster_name": t.context_pretty_cluster_name,
                                          "context_psp_element": t.context_psp_element,
                                          "context_stage": t.context_stage},
                              "metric": {"agg_fields_gauge_max": t.agg_fields_gauge_max,
                                         "agg_fields_gauge_sum": t.agg_fields_gauge_sum,
                                         "agg_fields_gauge_maxes": t.agg_fields_gauge_maxes,
                                         "agg_fields_gauge_sums": t.agg_fields_gauge_sums},
                              "timestamps": t.timestamps}},
                              unpack_fun=lambda t: t, pack_fun=default_pack_fun)
)

sink_tn = get_sink(window_tn, OUTPUT_TOPIC)

# TopologyNode
# tn = Tn.build(sink_tn)

# Kafka
tn = Streams.build(sink_tn)
Streams.streams(tn, progress=True)
