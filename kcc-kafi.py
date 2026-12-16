# Uptime: 98.779s, State size: 140707.93 KB, Source offsets: {'mgb.prod.app.kafka-cost-control.context-data': {0: 8174}, 'mgb.prod.app.kafka-cost-control.metrics-raw-telegraf-prod-tail': {0: 100000}}, Sink outputs: 1215 INFO:kafi.streams.streams:Committed {0: 8174} for source mgb.prod.app.kafka-cost-control.context-data.
# INFO:kafi.streams.streams:Committed {0: 100000} for source mgb.prod.app.kafka-cost-control.metrics-raw-telegraf-prod-tail.

CONTEXT_TOPIC = "mgb.prod.app.kafka-cost-control.context-data"
METRIC_TOPIC = "mgb.prod.app.kafka-cost-control.metrics-raw-telegraf-prod-tail"

OUTPUT_TOPIC = "agg"

#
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

def agg_fun(agg_d, d):
    agg_d1 = {"context": d["context"]["context"],
              "metric": {"fields": {"gauge_max": max(agg_d["metric"]["fields"]["gauge_max"], d["metric"]["fields"]["gauge_max"]) if "gauge_max" in d["metric"]["fields"] else agg_d["metric"]["fields"]["gauge_max"],
                                    "gauge_maxes": agg_d["metric"]["fields"]["gauge_maxes"] + [d["metric"]["fields"]["gauge_max"]] if "gauge_max" in d["metric"]["fields"] else agg_d["metric"]["fields"]["gauge_maxes"],
                                    "gauge_sum": agg_d["metric"]["fields"]["gauge_sum"] + d["metric"]["fields"]["gauge_sum"] if "gauge_sum" in d["metric"]["fields"] else agg_d["metric"]["fields"]["gauge_sum"],
                                    "gauge_sums": agg_d["metric"]["fields"]["gauge_sums"] + [d["metric"]["fields"]["gauge_sum"]] if "gauge_sum" in d["metric"]["fields"] else agg_d["metric"]["fields"]["gauge_sums"],
                                    "gauge": agg_d["metric"]["fields"]["gauge"] + d["metric"]["fields"]["gauge"] if "gauge" in d["metric"]["fields"] else agg_d["metric"]["fields"]["gauge"],
                                    "gauges": agg_d["metric"]["fields"]["gauge"] + [d["metric"]["fields"]["gauge"]] if "gauge" in d["metric"]["fields"] else agg_d["metric"]["fields"]["gauge"]}},
              "timestamps": agg_d["timestamps"] + [d["timestamp"]]}
    return agg_d1

window_tn = join_tn.group_by_agg_tumbling(ts_fun=ts_fun,
                                          key_fun=lambda d: d["context"]["context"].get("application", "") + "|" + d["metric"]["name"],
                                          size_int=size_int,
                                          agg_fun=agg_fun,
                                          agg_initial_any={"context": dict(),
                                                           "metric": {"fields": {"gauge_max": 0, "gauge_maxes": [], "gauge_sum": 0, "gauge_sums": [], "gauge": 0, "gauges": []}},
                                                           "timestamps": []},
                                          project_fun=lambda key, agg: {"key": key, "agg": agg}).map(lambda r: {"value": r})

sink_tn = get_sink(window_tn, OUTPUT_TOPIC)

# TopologyNode
# tn = Tn.build(sink_tn)

# Kafka
tn = Streams.build(sink_tn)
Streams.streams(tn, progress=True, progress_state=True)
