# | mgb.app.retail-forecast | Planning und Forecast, alter B-Code B110493, neuer B-Code B000426 | SO00003833 |
# | mgb.app.retail-frische | Warenwirtschaft Frische, alter B-Code B101587, neuer B-Code B000670 | SO00002607 |


from kafi.kafi import *

l = Local("local")
l.consume_batch_size(10000)
l.produce_batch_size(10000)

t = "mgb.prod.app.kafka-cost-control.metrics-raw-telegraf-qual"
l.filter_to(t, l, t+"_2026-12-12_13", lambda x: x["value"]["timestamp"] * 1000 >= to_millis("2026-12-12") and x["value"]["timestamp"] * 1000 < to_millis("2026-12-13"), offsets={0: 600000})
l.filter_to(t, l, t+"_2026-12-13_14", lambda x: x["value"]["timestamp"] * 1000 >= to_millis("2026-12-13") and x["value"]["timestamp"] * 1000 < to_millis("2026-12-14"), offsets={0: 600000})
l.filter_to(t, l, t+"_2026-12-14_15", lambda x: x["value"]["timestamp"] * 1000 >= to_millis("2026-12-14") and x["value"]["timestamp"] * 1000 < to_millis("2026-12-15"), offsets={0: 600000})
l.filter_to(t, l, t+"_2026-12-12_15", lambda x: x["value"]["timestamp"] * 1000 >= to_millis("2026-12-12") and x["value"]["timestamp"] * 1000 < to_millis("2026-12-15"), offsets={0: 600000})

t = "mgb.prod.app.kafka-cost-control.metrics-raw-telegraf-prod-10M"
l.filter_to(t, l, t+"_2026-12-12_13", lambda x: x["value"]["timestamp"] * 1000 >= to_millis("2026-12-12") and x["value"]["timestamp"] * 1000 < to_millis("2026-12-13"), offsets={0: 9000000})
l.filter_to(t, l, t+"_2026-12-13_14", lambda x: x["value"]["timestamp"] * 1000 >= to_millis("2026-12-13") and x["value"]["timestamp"] * 1000 < to_millis("2026-12-14"), offsets={0: 9000000})
l.filter_to(t, l, t+"_2026-12-14_15", lambda x: x["value"]["timestamp"] * 1000 >= to_millis("2026-12-14") and x["value"]["timestamp"] * 1000 < to_millis("2026-12-15"), offsets={0: 9000000})
l.filter_to(t, l, t+"_2026-12-12_15", lambda x: x["value"]["timestamp"] * 1000 >= to_millis("2026-12-12") and x["value"]["timestamp"] * 1000 < to_millis("2026-12-15"), offsets={0: 9000000})

t = "mgb.prod.app.kafka-cost-control.aggregated-table-friendly"
l.filter_to(t, l, t+"_2026-12-12_13", lambda x: x["value"]["startTime"][:19] >= "2026-12-12 00:00:00" and x["value"]["startTime"][:19] < "2026-12-13 00:00:00", offsets={0: 800000})
l.filter_to(t, l, t+"_2026-12-13_14", lambda x: x["value"]["startTime"][:19] >= "2026-12-13 00:00:00" and x["value"]["startTime"][:19] < "2026-12-14 00:00:00", offsets={0: 800000})
l.filter_to(t, l, t+"_2026-12-14_15", lambda x: x["value"]["startTime"][:19] >= "2026-12-14 00:00:00" and x["value"]["startTime"][:19] < "2026-12-15 00:00:00", offsets={0: 800000})
l.filter_to(t, l, t+"_2026-12-12_15", lambda x: x["value"]["startTime"][:19] >= "2026-12-12 00:00:00" and x["value"]["startTime"][:19] < "2026-12-15 00:00:00", offsets={0: 800000})
