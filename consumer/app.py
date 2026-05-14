import json
import os
from datetime import datetime

import mysql.connector
from google.cloud import pubsub_v1
from pydantic import BaseModel, ValidationError


PROJECT_ID = os.getenv("GCP_PROJECT_ID")
TOPIC_ID = os.getenv("PUBSUB_TOPIC_RAW")

MYSQL_HOST = os.getenv("MYSQL_HOST")
MYSQL_USER = os.getenv("MYSQL_USER")
MYSQL_PASSWORD = os.getenv("MYSQL_PASSWORD")
MYSQL_DATABASE = os.getenv("MYSQL_DATABASE")


class SensorData(BaseModel):
    device_id: str
    timestamp_utc: datetime
    temperature_celsius: float
    humidity_percent: float


def get_db_connection():
    return mysql.connector.connect(
        host=MYSQL_HOST,
        user=MYSQL_USER,
        password=MYSQL_PASSWORD,
        database=MYSQL_DATABASE
    )


def validate_ranges(data):
    if not (-50 <= data.temperature_celsius <= 100):
        return False

    if not (0 <= data.humidity_percent <= 100):
        return False

    return True


def save_to_db(data):
    conn = get_db_connection()
    cursor = conn.cursor()

    query = """
    INSERT INTO sensor_readings
    (
        device_id,
        timestamp_utc,
        temperature_celsius,
        humidity_percent,
        processing_timestamp_utc
    )
    VALUES (%s, %s, %s, %s, %s)
    """

    values = (
        data.device_id,
        data.timestamp_utc,
        data.temperature_celsius,
        data.humidity_percent,
        datetime.utcnow()
    )

    cursor.execute(query, values)

    conn.commit()

    cursor.close()
    conn.close()


def callback(message):
    try:
        payload = json.loads(message.data.decode("utf-8"))

        validated_data = SensorData(**payload)

        if not validate_ranges(validated_data):
            print("Invalid sensor ranges")
            message.nack()
            return

        save_to_db(validated_data)

        print(f"Saved: {payload}")

        message.ack()

    except ValidationError as ve:
        print(f"Validation Error: {ve}")
        message.nack()

    except Exception as e:
        print(f"Error: {e}")
        message.nack()


subscriber = pubsub_v1.SubscriberClient()

subscription_path = subscriber.subscription_path(
    PROJECT_ID,
    "iot-subscription"
)

streaming_pull_future = subscriber.subscribe(
    subscription_path,
    callback=callback
)

print("Listening for messages...")

with subscriber:
    streaming_pull_future.result()
