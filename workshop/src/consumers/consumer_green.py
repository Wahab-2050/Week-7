import json

from kafka import KafkaConsumer

consumer = KafkaConsumer(
    "green-trips",
    bootstrap_servers=["localhost:9092"],
    auto_offset_reset="earliest",
    enable_auto_commit=False,
    consumer_timeout_ms=5000,
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
)

total = 0
gt_5 = 0
for message in consumer:
    total += 1
    dist = message.value.get("trip_distance")
    if dist is not None and dist > 5.0:
        gt_5 += 1

consumer.close()
print(f"Total messages read: {total}")
print(f"Trips with trip_distance > 5.0: {gt_5}")
