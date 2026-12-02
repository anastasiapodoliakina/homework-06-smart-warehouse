import io
import json
import struct
from functools import lru_cache
from pathlib import Path

import requests
from confluent_kafka import Producer
from fastavro import parse_schema, schemaless_reader, schemaless_writer

BROKER = "kafka:9092"
REGISTRY = "http://schema-registry:8081"
TOPIC = "warehouse-events"
DLQ = "warehouse-events-dlq"
GROUP = "warehouse-state-consumer"
RECEIVED = "warehouse.ProductReceived"
SCHEMAS = {
    "product-received-v1": f"{TOPIC}-{RECEIVED}",
    "product-received-v2": f"{TOPIC}-{RECEIVED}",
    "warehouse-event": f"{TOPIC}-warehouse.WarehouseEvent",
}
SCHEMA_DIR = Path(__file__).resolve().parents[1] / "schemas"


def registry(method, path, **kwargs):
    response = requests.request(method, REGISTRY + path, timeout=5, **kwargs)
    response.raise_for_status()
    return response.json()


def schema_request(name):
    schema = json.loads((SCHEMA_DIR / f"{name}.avsc").read_text())
    return {"schema": json.dumps(schema), "schemaType": "AVRO"}


def register_schemas():
    for subject in dict.fromkeys(SCHEMAS.values()):
        registry("PUT", f"/config/{subject}", json={"compatibility": "BACKWARD"})
    for name, subject in SCHEMAS.items():
        registry("POST", f"/subjects/{subject}/versions", json=schema_request(name))


@lru_cache
def writer_schema(name):
    payload = schema_request(name)
    registered = registry("POST", f"/subjects/{SCHEMAS[name]}", json=payload)
    return registered["id"], parse_schema(json.loads(payload["schema"]))


@lru_cache
def reader_schema(schema_id):
    return parse_schema(json.loads(registry("GET", f"/schemas/ids/{schema_id}")["schema"]))


def encode(event, name):
    schema_id, schema = writer_schema(name)
    data = io.BytesIO()
    data.write(struct.pack(">BI", 0, schema_id))
    schemaless_writer(data, schema, event)
    return data.getvalue()


def decode(payload):
    if not payload or len(payload) < 5 or payload[0] != 0:
        raise ValueError("Ожидается Avro-сообщение с идентификатором Schema Registry")
    try:
        schema = reader_schema(struct.unpack_from(">I", payload, 1)[0])
    except requests.HTTPError as error:
        if error.response.status_code == 404:
            raise ValueError("Идентификатор схемы отсутствует в Schema Registry") from error
        raise
    data = io.BytesIO(payload[5:])
    try:
        event = schemaless_reader(data, schema)
    except (ValueError, EOFError, IndexError, TypeError, UnicodeError) as error:
        raise ValueError("Не удалось прочитать сообщение Avro") from error
    if data.read(1):
        raise ValueError("После Avro-сообщения остались лишние байты")
    if schema["name"] == RECEIVED:
        event["event_type"] = "PRODUCT_RECEIVED"
    if schema["name"] not in (RECEIVED, "warehouse.WarehouseEvent"):
        raise ValueError(f"Неизвестная схема: {schema['name']}")
    return event


def producer():
    return Producer({"bootstrap.servers": BROKER, "enable.idempotence": True,
                     "acks": "all", "message.timeout.ms": 5000})


def publish(client, topic, key, payload):
    result = []
    client.produce(topic, key=key, value=payload,
                   on_delivery=lambda error, message: result.append((error, message)))
    if client.flush(7) or not result:
        raise RuntimeError(f"Не получено подтверждение Kafka для {topic}")
    error, message = result[0]
    if error is not None:
        raise RuntimeError(str(error))
    return message
