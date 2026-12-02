import json
import logging
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from threading import Lock
from typing import Annotated, Literal
from uuid import uuid4

from cassandra import DriverException
from confluent_kafka import KafkaException
from confluent_kafka.admin import AdminClient
from fastapi import Body, FastAPI, HTTPException, Response
from fastapi.openapi.docs import get_swagger_ui_html
from fastapi.staticfiles import StaticFiles
from prometheus_client import CONTENT_TYPE_LATEST, CollectorRegistry, REGISTRY, generate_latest
from prometheus_client.core import GaugeMetricFamily
from pydantic import BaseModel, ConfigDict, Field
from requests import RequestException, post

from app.consumer import Worker, lag
from app.kafka import BROKER, TOPIC, encode, producer, publish
from app.warehouse import KEYSPACE, cluster, get_state

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)


class LagCollector:
    def collect(self):
        metric = GaugeMetricFamily("consumer_lag", "Конец партиции минус подтверждённый offset",
                                   labels=["partition"])
        try:
            metric.add_metric(["0"], lag())
        except KafkaException:
            log.warning("Не удалось получить lag из Kafka", exc_info=True)
        yield metric


lag_registry = CollectorRegistry(auto_describe=False)
lag_registry.register(LagCollector())


def swagger(app):
    app.mount("/swagger/5.31.0", StaticFiles(directory=Path(__file__).with_name("swagger")))

    @app.get("/docs", include_in_schema=False)
    def docs():
        return get_swagger_ui_html(openapi_url=app.openapi_url, title=app.title,
                                   swagger_js_url="/swagger/5.31.0/swagger-ui-bundle.js",
                                   swagger_css_url="/swagger/5.31.0/swagger-ui.css",
                                   swagger_favicon_url="/swagger/5.31.0/favicon-32x32.png")


class OrderItem(BaseModel):
    product_id: str
    zone_id: str
    quantity: int


class Event(BaseModel):
    model_config = ConfigDict(extra="forbid")
    event_type: Literal["PRODUCT_RECEIVED", "PRODUCT_SHIPPED", "PRODUCT_MOVED", "PRODUCT_RESERVED",
                        "PRODUCT_RELEASED", "INVENTORY_COUNTED", "ORDER_CREATED", "ORDER_COMPLETED"]
    event_id: str = Field(default_factory=lambda: str(uuid4()))
    timestamp: str = Field(default_factory=lambda: datetime.now(timezone.utc).isoformat())
    product_id: str | None = None
    zone_id: str | None = None
    to_zone_id: str | None = None
    quantity: int | None = None
    counted_quantity: int | None = None
    order_id: str | None = None
    items: list[OrderItem] | None = None
    supplier_id: str | None = None


@asynccontextmanager
async def producer_startup(app):
    app.state.producer = producer()
    app.state.lock = Lock()
    yield


wms = FastAPI(title="Smart Warehouse · WMS", openapi_url=None, docs_url=None, redoc_url=None,
              lifespan=producer_startup)


EventBody = Annotated[Event, Body(openapi_examples={
    "v1": {"summary": "Приёмка V1", "value": {
        "event_type": "PRODUCT_RECEIVED", "product_id": "SKU-001", "zone_id": "ZONE-A", "quantity": 100}},
    "v2": {"summary": "Приёмка V2", "value": {
        "event_type": "PRODUCT_RECEIVED", "product_id": "SKU-002", "zone_id": "ZONE-A",
        "quantity": 50, "supplier_id": "SUP-001"}},
    "invalid": {"summary": "Невалидная отгрузка для DLQ", "value": {
        "event_type": "PRODUCT_SHIPPED", "product_id": "SKU-001", "zone_id": "ZONE-A", "quantity": -5}},
})]


@wms.post("/events", status_code=202)
def send_event(event: EventBody):
    data = event.model_dump(exclude_none=True)
    name = "warehouse-event"
    if event.event_type == "PRODUCT_RECEIVED":
        if not {"product_id", "zone_id", "quantity"} <= data.keys():
            raise HTTPException(422, "Для PRODUCT_RECEIVED укажите product_id, zone_id и quantity")
        name = "product-received-v2" if "supplier_id" in event.model_fields_set else "product-received-v1"
        allowed = {"event_id", "timestamp", "product_id", "zone_id", "quantity", "supplier_id"}
    else:
        allowed = {"event_id", "timestamp", "event_type", "product_id", "zone_id", "to_zone_id",
                   "quantity", "counted_quantity", "order_id", "items"}
    if data.keys() - allowed - {"event_type"}:
        raise HTTPException(422, "Поле не входит в Avro-схему события")
    try:
        payload = encode({key: value for key, value in data.items() if key in allowed}, name)
        with wms.state.lock:
            message = publish(wms.state.producer, TOPIC, event.event_id, payload)
    except (ValueError, OverflowError) as error:
        raise HTTPException(422, str(error)) from error
    except (RequestException, RuntimeError, KafkaException, BufferError) as error:
        log.exception("Публикация события не удалась")
        raise HTTPException(503, "Не удалось опубликовать событие в Kafka") from error
    return {"event_id": event.event_id, "partition": message.partition(), "offset": message.offset()}


@wms.get("/metrics", include_in_schema=False)
def observer_metrics():
    return Response(generate_latest(lag_registry), media_type=CONTENT_TYPE_LATEST)


@asynccontextmanager
async def consumer_startup(app):
    with cluster() as database:
        app.state.session = database.connect(KEYSPACE)
        app.state.admin = AdminClient({"bootstrap.servers": BROKER})
        worker = app.state.worker = Worker()
        worker.thread.start()
        try:
            yield
        finally:
            worker.stop.set()
            worker.thread.join(timeout=10)


consumer = FastAPI(title="Smart Warehouse", docs_url=None, redoc_url=None,
                   lifespan=consumer_startup)
swagger(consumer)


@consumer.post("/events", status_code=202, tags=["События"])
def submit_event(event: EventBody):
    try:
        upstream = post("http://wms:8000/events", json=event.model_dump(exclude_unset=True), timeout=15)
    except RequestException as error:
        raise HTTPException(503, "WMS недоступен") from error
    return Response(content=upstream.content, status_code=upstream.status_code, media_type="application/json")


@consumer.get("/health")
def health():
    if not consumer.state.worker.assigned:
        raise HTTPException(503, "Consumer не получил партицию Kafka")
    try:
        topic = consumer.state.admin.list_topics(TOPIC, timeout=3).topics[TOPIC]
        if topic.error or any(partition.leader < 0 for partition in topic.partitions.values()):
            raise HTTPException(503, "Партиция Kafka недоступна")
        get_state(consumer.state.session, "inventory_by_product", "__health__").one()
    except (DriverException, KafkaException, KeyError) as error:
        raise HTTPException(503, "Kafka или Cassandra недоступна") from error
    return {"status": "ok"}


@consumer.get("/metrics")
def metrics():
    return Response(generate_latest(REGISTRY) + generate_latest(lag_registry), media_type=CONTENT_TYPE_LATEST)


def read(table, *key, many=False):
    try:
        result = get_state(consumer.state.session, table, *key)
        if many:
            return [row._asdict() for row in result]
        row = result.one()
    except DriverException as error:
        raise HTTPException(503, "Cassandra недоступна") from error
    if row is None:
        raise HTTPException(404, "Запись не найдена")
    data = row._asdict()
    data.pop("last_event_at", None)
    return data


@consumer.get("/inventory/products/{product_id}")
def product_total(product_id: str):
    return read("inventory_by_product", product_id)


@consumer.get("/inventory/products/{product_id}/zones")
def product_zones(product_id: str):
    return read("inventory_by_product_zone", product_id, many=True)


@consumer.get("/inventory/products/{product_id}/zones/{zone_id}")
def zone_stock(product_id: str, zone_id: str):
    return read("inventory_by_product_zone", product_id, zone_id)


@consumer.get("/inventory/zones/{zone_id}")
def zone_products(zone_id: str):
    return read("inventory_by_zone", zone_id, many=True)


@consumer.get("/orders/{order_id}")
def order_status(order_id: str):
    order = read("orders_by_id", order_id)
    order["items"] = json.loads(order["items"])
    return order
