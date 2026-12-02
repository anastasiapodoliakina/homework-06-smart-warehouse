import logging
import time
from pathlib import Path

from confluent_kafka import KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

from app.kafka import BROKER, DLQ, TOPIC, register_schemas
from app.warehouse import cluster

logging.basicConfig(level=logging.INFO)


def initialize():
    with cluster() as database:
        session = database.connect()
        schema = Path(__file__).resolve().parents[1] / "schema.cql"
        for cql in schema.read_text().split(";"):
            if cql.strip():
                session.execute(cql, timeout=30)
    admin = AdminClient({"bootstrap.servers": BROKER})
    topics = admin.list_topics(timeout=5).topics
    missing = [NewTopic(topic, num_partitions=1, replication_factor=1)
               for topic in (TOPIC, DLQ) if topic not in topics]
    if missing:
        for future in admin.create_topics(missing, request_timeout=10).values():
            future.result()
    if len(admin.list_topics(TOPIC, timeout=5).topics[TOPIC].partitions) != 1:
        raise KafkaException(f"{TOPIC} должен иметь ровно одну партицию")
    register_schemas()


if __name__ == "__main__":
    for attempt in range(30):
        try:
            initialize()
            break
        except Exception:
            logging.exception("Не удалось инициализировать склад")
            if attempt == 29:
                raise
            time.sleep(4)
