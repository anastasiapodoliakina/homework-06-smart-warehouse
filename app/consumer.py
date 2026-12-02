import base64
import json
import logging
import threading
from datetime import datetime, timezone

from cassandra import DriverException
from confluent_kafka import Consumer, KafkaException, TopicPartition
from prometheus_client import Counter, Histogram
from requests import RequestException

from app.kafka import BROKER, DLQ, GROUP, TOPIC, decode, producer, publish
from app.warehouse import KEYSPACE, InvalidEvent, cluster, plan

log = logging.getLogger(__name__)
processed = Counter("events_processed_total", "Складские события, записанные в Cassandra", ["event_type"])
duration = Histogram("event_processing_duration_seconds", "Время обработки события")
write_errors = Counter("cassandra_write_errors_total", "Неудачные попытки записи в Cassandra")


def client():
    return Consumer({"bootstrap.servers": BROKER, "group.id": GROUP,
                     "auto.offset.reset": "earliest", "enable.auto.commit": False,
                     "enable.auto.offset.store": False, "max.poll.interval.ms": 1800000})


def lag():
    inspector = client()
    try:
        partition = TopicPartition(TOPIC, 0)
        low, high = inspector.get_watermark_offsets(partition, timeout=3)
        committed = inspector.committed([partition], timeout=3)[0].offset
        return max(0, high - max(low, committed))
    finally:
        inspector.close()


def reject(dlq, message, original, reason, code):
    payload = {
        "original_event": original,
        "error_reason": str(reason),
        "error_code": code,
        "failed_at": datetime.now(timezone.utc).isoformat(),
        "kafka_metadata": {"partition": message.partition(), "offset": message.offset()},
    }
    publish(dlq, DLQ, f"{message.partition()}:{message.offset()}",
            json.dumps(payload, ensure_ascii=False).encode())
    log.warning("DLQ event_id=%s event_type=%s partition=%s offset=%s: %s",
                (original or {}).get("event_id"), (original or {}).get("event_type"),
                message.partition(), message.offset(), reason)


def handle(session, dlq, message, stop):
    try:
        event = decode(message.value())
    except ValueError as error:
        raw = message.value()
        reject(dlq, message, {"avro_base64": base64.b64encode(raw).decode()} if raw is not None else None,
               error, "DESERIALIZATION_ERROR")
        return True

    try:
        batch, status = plan(session, event, message.offset())
    except InvalidEvent as error:
        reject(dlq, message, event, error, "VALIDATION_ERROR")
        return True

    while batch is not None:
        try:
            session.execute(batch)
            break
        except DriverException:
            write_errors.inc()
            log.exception("Повтор записи того же batch для offset=%s", message.offset())
            if stop.wait(2):
                return False
    if status == "processed":
        processed.labels(event["event_type"]).inc()
    log.info("event_id=%s event_type=%s partition=%s offset=%s status=%s",
             event["event_id"], event["event_type"], message.partition(), message.offset(), status)
    return True


class Worker:
    def __init__(self):
        self.assigned = False
        self.stop = threading.Event()
        self.thread = threading.Thread(target=self.run, name="warehouse-consumer", daemon=True)

    def run(self):
        while not self.stop.is_set():
            try:
                with cluster() as database:
                    self.consume(database.connect(KEYSPACE))
            except Exception:
                log.exception("Подключение consumer прервано")
                self.stop.wait(2)

    def consume(self, session):
        consumer = client()
        dlq = producer()

        def assigned(_, partitions):
            self.assigned = bool(partitions)

        def revoked(_, partitions):
            self.assigned = False

        try:
            consumer.subscribe([TOPIC], on_assign=assigned, on_revoke=revoked, on_lost=revoked)
            while not self.stop.is_set():
                message = consumer.poll(1)
                if message is None:
                    continue
                if message.error():
                    raise KafkaException(message.error())
                with duration.time():
                    while not self.stop.is_set():
                        try:
                            if handle(session, dlq, message, self.stop):
                                result = consumer.commit(message=message, asynchronous=False)
                                for partition in result:
                                    if partition.error:
                                        raise KafkaException(partition.error)
                            break
                        except (DriverException, RequestException, BufferError, RuntimeError):
                            log.exception("Временная ошибка обработки offset=%s", message.offset())
                            self.stop.wait(2)
        finally:
            self.assigned = False
            consumer.close()
