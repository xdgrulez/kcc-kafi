CONTEXT_TOPIC = "mgb.prod.app.kafka-cost-control.context-data"
METRIC_TOPIC = "mgb.prod.app.kafka-cost-control.metrics-raw-telegraf-prod-tail"

OUTPUT_TOPIC = "agg"

#
import copy, re

# from kafi.streams.topologynode import TopologyNode as Tn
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
c = Cluster({"kafka": {"bootstrap.servers": "localhost:9092"}, "kafi": {"consume.timeout": 0.1, "consume.batch.size": 500}})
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
    .map(lambda r: r["value"])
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
def ts_fun(r):
    return r["timestamp"] * 1000
size_int = 1000 * 60 * 60 * 1
allowed_lateness_int=1000 * 60 * 60 * 21

metrics_tn = (
    get_source(METRIC_TOPIC)
    .map(lambda r: r["value"])
)

metrics_expiry_tn = (
    metrics_tn
    .filter(lambda r: r["name"] == "confluent_kafka_server_retained_bytes")
    .expire_tumbling(ts_fun=ts_fun, size_int=size_int, allowed_lateness_int=allowed_lateness_int)
)

# def join_pred_fun(regex, topic_str):
#     pattern = re.compile(regex)
#     #
#     return pattern.match(topic_str) is not None

# join_tn = (
#     contexts_tn
#    .join_pred(metrics_expiry_tn,
#          predicate_fun=lambda c, m: join_pred_fun(c["regex"], m["tags"]["topic"]),
#          project_fun=lambda c, m: {"context": {"entityType": c["entityType"],
#                                                "regex": c["regex"],
#                                                "context": c["context"]},
#                                     "metric": {"fields": m["fields"],
#                                                "name": m["name"],
#                                                "tags": {"topic": m["tags"]["topic"]}},
#                                     "timestamp": m["timestamp"]})
# )

join_tn = (
    contexts_tn
   .join(metrics_expiry_tn,
         left_key_fun=lambda c: c["regex"].replace("[.]", "."),
         right_key_fun=lambda m: m["tags"]["topic"],
         project_fun=lambda c, m: {"context": {"entityType": c["entityType"],
                                               "regex": c["regex"],
                                               "context": c["context"]},
                                    "metric": {"fields": m["fields"],
                                               "name": m["name"],
                                               "tags": {"topic": m["tags"]["topic"]}},
                                    "timestamp": m["timestamp"]})
)

def get_app_context(joined_r):
    ctx = joined_r["context"]
    # app = "unknown_app"
    metric_name = joined_r["metric"]["name"]
    app = ctx["context"].get("application", "unknown_app")
    # for c in ctx["context"]:
    #     if c["key"] == "application":
    #         app = c["value"]
    return app + "|" + metric_name

def combine_metrics(agg_r, r):
    """
    Generates a deep-copy of agg_r and adds the counter_diff of r to the counter_diff of agg_r.
    :param agg_r:
    :param r:
    :return:
    """
    agg_r = copy.deepcopy(agg_r)
    if "gauge_max" in agg_r["fields"]:
        agg_r["fields"]["gauge_max"] += r["fields"]["gauge_max"]
        agg_r["fields"]["gauge_maxs"] += [r["fields"]["gauge_max"]]
    return agg_r

def agg_fun(agg_r, r):
    x = {"context": r["context"]["context"],
         "metric": combine_metrics(agg_r["metric"], r["metric"]),
         "timestamps": agg_r.get("timestamps", []) + [r["timestamp"]]}
    return x

def proj_fun(key, agg):
    x = {"agg": agg, "key": key}
    return x

window_tn = join_tn.group_by_agg_tumbling(ts_fun=ts_fun,
                                          key_fun=get_app_context,
                                          size_int=size_int,
                                          agg_fun=agg_fun,
                                          agg_initial_any={"context": dict(),
                                                           "metric": {"fields": {"gauge_max": 0, "gauge_maxs": []}},
                                                           "timestamps": []},
                                          project_fun=proj_fun).map(lambda r: {"value": r})

sink_tn = get_sink(window_tn, OUTPUT_TOPIC)

# TopologyNode
# tn = Tn.build(sink_tn)

# Kafka
tn = Streams.build(sink_tn)
Streams.streams(tn, progress=True)
