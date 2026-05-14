import json
import os
import random
import time
from datetime import datetime

from google.cloud import pubsub_v1

PROJECT_ID = os.getenv("GCP_PROJECT_ID")
TOPIC_ID = os.getenv("PUBSUB_TOPIC_RAW")

publisher = pubsub_v1.PublisherClient()

topic_path = publisher.topic_path(PROJECT_ID, TOPIC_ID)


def generate_sensor_data():
    return {
        "device_id": f"device-{random.randint(1, 10)}",
        "timestamp_utc": datetime.utcnow().isoformat(),
        "temperature_celsius": round(random.uniform(20, 40), 2),
        "humidity_percent": round(random.uniform(30, 90), 2)
    }


def publish_message(data):
    message_json = json.dumps(data)
    future = publisher.publish(
        topic_path,
        message_json.encode("utf-8")
    )
    print(f"Published: {message_json}")
    future.result()


while True:
    try:
        sensor_data = generate_sensor_data()
        publish_message(sensor_data)
        time.sleep(5)

    except Exception as e:
        print(f"Error: {e}")
        time.sleep(5)
