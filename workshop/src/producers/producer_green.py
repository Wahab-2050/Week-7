import json
from time import time

import pandas as pd
from kafka import KafkaProducer

TOPIC = "green-trips"
COLUMNS = [
    "lpep_pickup_datetime",
    "lpep_dropoff_datetime",
    "PULocationID",
    "DOLocationID",
    "passenger_count",
    "trip_distance",
    "tip_amount",
    "total_amount",
]

df = pd.read_parquet("green_tripdata_2025-10.parquet", columns=COLUMNS)
df["lpep_pickup_datetime"] = pd.to_datetime(df["lpep_pickup_datetime"]).dt.strftime("%Y-%m-%d %H:%M:%S")
df["lpep_dropoff_datetime"] = pd.to_datetime(df["lpep_dropoff_datetime"]).dt.strftime("%Y-%m-%d %H:%M:%S")
df = df.astype(object).where(pd.notna(df), None)
records = df.to_dict(orient="records")

producer = KafkaProducer(
    bootstrap_servers=["localhost:9092"],
    value_serializer=lambda v: json.dumps(v, allow_nan=False).encode("utf-8"),
)

t0 = time()
for row in records:
    producer.send(TOPIC, value=row)
producer.flush()
t1 = time()

producer.close()
print(f"Sent {len(records)} rows")
print(f"took {(t1 - t0):.2f} seconds")
