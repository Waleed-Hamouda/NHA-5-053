"""Kafka -> Snowflake consumer: batches readings into IOT_DB.RAW.SENSOR_READINGS."""
from __future__ import annotations

import json
import os
import time

import snowflake.connector
from dotenv import load_dotenv
from kafka import KafkaConsumer

load_dotenv()

KAFKA_SERVERS = os.getenv("KAFKA_SERVERS", "localhost:19092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "sensor-readings")
KAFKA_GROUP_ID = os.getenv("KAFKA_GROUP_ID", "snowflake-consumer-group")

BATCH_SIZE = 200
BATCH_TIMEOUT_SECONDS = 2.0

INSERT_SQL = """
INSERT INTO SENSOR_READINGS
    (TS, DEVICE_ID, CLIENT, SITE, ROOM_TYPE, TEMPERATURE, HUMIDITY, KAFKA_OFFSET)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
"""


def connect_snowflake():
    key_file = os.getenv("SNOWFLAKE_PRIVATE_KEY_FILE")
    auth = {"private_key_file": key_file} if key_file else {"authenticator": "OAUTH_AUTHORIZATION_CODE"}
    con = snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        role=os.getenv("SNOWFLAKE_ROLE", "ACCOUNTADMIN"),
        warehouse=os.getenv("SNOWFLAKE_WAREHOUSE", "IOT_WH"),
        database=os.getenv("SNOWFLAKE_DATABASE", "IOT_DB"),
        schema=os.getenv("SNOWFLAKE_SCHEMA", "RAW"),
        session_parameters={"TIMEZONE": "UTC"},  # INGESTED_AT defaults to the session time
        **auth,
    )
    print("[snowflake] connected")
    return con


def create_consumer() -> KafkaConsumer:
    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_SERVERS,
        group_id=KAFKA_GROUP_ID,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        value_deserializer=lambda value: json.loads(value.decode("utf-8")),
    )
    print(f"[kafka] listening to {KAFKA_TOPIC}")
    return consumer


def to_row(message) -> tuple:
    data = message.value
    return (
        data.get("timestamp"),
        data.get("device_id"),
        data.get("client"),
        data.get("site"),
        data.get("room_type"),
        data.get("temperature"),
        data.get("humidity"),
        message.offset,
    )


def main() -> None:
    con = consumer = None
    try:
        con = connect_snowflake()
        cursor = con.cursor()
        consumer = create_consumer()

        batch: list[tuple] = []
        last_flush = time.time()
        total = 0

        while True:
            records = consumer.poll(timeout_ms=1000, max_records=BATCH_SIZE)
            for messages in records.values():
                batch.extend(to_row(m) for m in messages)

            if len(batch) >= BATCH_SIZE or (batch and time.time() - last_flush >= BATCH_TIMEOUT_SECONDS):
                try:
                    cursor.executemany(INSERT_SQL, batch)
                    con.commit()
                except Exception:
                    con.rollback()
                    raise
                # offsets are committed only after Snowflake has the rows (at-least-once)
                consumer.commit()
                total += len(batch)
                print(f"[snowflake] inserted {len(batch)} rows; total={total}")
                batch.clear()
                last_flush = time.time()

    except KeyboardInterrupt:
        print("[consumer] stopping")
    finally:
        if consumer is not None:
            consumer.close()
        if con is not None:
            con.close()
        print("[consumer] closed")


if __name__ == "__main__":
    main()
