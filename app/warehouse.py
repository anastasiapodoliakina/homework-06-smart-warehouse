import json
from datetime import datetime, timezone

from cassandra import ConsistencyLevel
from cassandra.cluster import Cluster
from cassandra.query import BatchStatement, BatchType, SimpleStatement

NODES = ["cassandra-1", "cassandra-2", "cassandra-3"]
KEYSPACE = "warehouse"
MAX_QUANTITY = 2**63 - 1
STOCK_TABLES = {
    "inventory_by_product_zone": ("product_id", "zone_id"),
    "inventory_by_zone": ("zone_id", "product_id"),
    "inventory_by_product": ("product_id",),
    "orders_by_id": ("order_id",),
}


class InvalidEvent(ValueError):
    pass


def query(session, cql, args=()):
    return session.execute(SimpleStatement(cql, consistency_level=ConsistencyLevel.QUORUM), args)


def get_state(session, table, *key):
    columns = STOCK_TABLES[table]
    where = " AND ".join(f"{column} = %s" for column in columns[:len(key)])
    return query(session, f"SELECT * FROM {table} WHERE {where}", key)


def identifier(event, field):
    value = event.get(field)
    if not isinstance(value, str) or not value.strip():
        raise InvalidEvent(f"Требуется непустое поле {field}")
    return value


def quantity(event, field="quantity", minimum=1):
    value = event.get(field)
    if type(value) is not int or not minimum <= value <= MAX_QUANTITY:
        raise InvalidEvent(f"{field} должно быть целым числом от {minimum} до {MAX_QUANTITY}: {value!r}")
    return value


def event_time(event):
    try:
        timestamp = datetime.fromisoformat(identifier(event, "timestamp").replace("Z", "+00:00"))
        if timestamp.utcoffset() is None:
            raise ValueError()
        elapsed = timestamp - datetime(1970, 1, 1, tzinfo=timezone.utc)
        return elapsed // (datetime.resolution)
    except ValueError as error:
        raise InvalidEvent("timestamp должен быть ISO 8601 с часовым поясом") from error


def operations(session, event, event_type, stamp):
    """Вернуть изменения зон и, для заказа, его новое состояние."""
    if event_type in ("ORDER_CREATED", "ORDER_COMPLETED"):
        order_id = identifier(event, "order_id")
        previous = get_state(session, "orders_by_id", order_id).one()
        if previous and stamp <= previous.last_event_at:
            return [], None, True
        if event_type == "ORDER_CREATED":
            if previous:
                raise InvalidEvent(f"Заказ {order_id} уже существует")
            items = event.get("items")
            if not items:
                raise InvalidEvent("Требуется хотя бы одна позиция заказа")
            status = "CREATED"
        else:
            if not previous or previous.status != "CREATED":
                raise InvalidEvent(f"Для завершения нужен заказ {order_id} со статусом CREATED")
            items = json.loads(previous.items)
            status = "COMPLETED"
        changes = []
        for item in items:
            product, zone = identifier(item, "product_id"), identifier(item, "zone_id")
            count = quantity(item)
            changes.append((product, zone, -count, count) if status == "CREATED"
                           else (product, zone, 0, -count))
        return changes, (order_id, status, json.dumps(items, ensure_ascii=False), stamp), False

    product, zone = identifier(event, "product_id"), identifier(event, "zone_id")
    if event_type == "INVENTORY_COUNTED":
        return [(product, zone, None, quantity(event, "counted_quantity", 0))], None, False
    count = quantity(event)
    if event_type == "PRODUCT_MOVED":
        target = identifier(event, "to_zone_id")
        if target == zone:
            raise InvalidEvent("Зоны отправления и назначения совпадают")
        return [(product, zone, -count, 0), (product, target, count, 0)], None, False
    deltas = {
        "PRODUCT_RECEIVED": (count, 0),
        "PRODUCT_SHIPPED": (-count, 0),
        "PRODUCT_RESERVED": (-count, count),
        "PRODUCT_RELEASED": (count, -count),
    }
    if event_type not in deltas:
        raise InvalidEvent(f"Неизвестный тип события: {event_type}")
    available, reserved = deltas[event_type]
    return [(product, zone, available, reserved)], None, False


def to_batch(event_id, mutations, offset):
    # The single Kafka partition gives each mutation a stable, increasing write timestamp.
    batch = BatchStatement(batch_type=BatchType.LOGGED, consistency_level=ConsistencyLevel.QUORUM)
    for table, columns, values in mutations:
        placeholders = ", ".join(["%s"] * len(values))
        batch.add(f"INSERT INTO {table} ({columns}) VALUES ({placeholders}) USING TIMESTAMP %s",
                  (*values, offset + 1))
    batch.add("UPDATE processed_events USING TIMESTAMP %s SET applied = true WHERE event_id = %s",
              (offset + 1, event_id))
    return batch


def save_plan(session, event_id, offset, mutations, outcome):
    # A replay reuses these absolute values even if some batch writes already reached Cassandra.
    query(session, """INSERT INTO processed_events (event_id, source_offset, mutations, outcome)
                      VALUES (%s, %s, %s, %s) USING TIMESTAMP %s""",
          (event_id, offset, json.dumps(mutations, ensure_ascii=False), outcome, offset + 1))
    return to_batch(event_id, mutations, offset), outcome


def plan(session, event, offset):
    event_id = identifier(event, "event_id")
    previous = query(session, "SELECT * FROM processed_events WHERE event_id = %s", (event_id,)).one()
    if previous:
        if previous.source_offset == offset:
            return (to_batch(event_id, json.loads(previous.mutations), offset),
                    "duplicate" if previous.applied else previous.outcome)
        if previous.applied:
            return None, "duplicate"
        raise RuntimeError(f"Предыдущее событие {event_id} ещё не записано")
    event_type = identifier(event, "event_type")
    stamp = event_time(event)
    changes, order, stale = operations(session, event, event_type, stamp)
    totals = {}
    for product, _, _, _ in changes:
        if product not in totals:
            old = get_state(session, "inventory_by_product", product).one()
            if old and stamp <= old.last_event_at:
                stale = True
                break
            totals[product] = [old.total_available, old.total_reserved] if old else [0, 0]

    if stale:
        return save_plan(session, event_id, offset, [], "stale")

    rows = {}
    for product, zone, delta_available, delta_reserved in changes:
        key = (product, zone)
        if key in rows:
            available, reserved, supplier = rows[key]
        else:
            old = get_state(session, "inventory_by_product_zone", *key).one()
            available, reserved, supplier = (
                (old.available_quantity, old.reserved_quantity, old.supplier_id) if old else (0, 0, None)
            )
        if delta_available is None:
            new_available, new_reserved = delta_reserved, reserved
        else:
            new_available, new_reserved = available + delta_available, reserved + delta_reserved
        if min(new_available, new_reserved) < 0:
            raise InvalidEvent(f"Недостаточно товара {product} в зоне {zone}")
        if max(new_available, new_reserved) > MAX_QUANTITY:
            raise InvalidEvent(f"Остаток {product} в зоне {zone} превышает диапазон bigint")
        if event_type == "PRODUCT_RECEIVED":
            supplier = event["supplier_id"] if "supplier_id" in event else None
        rows[key] = (new_available, new_reserved, supplier)
        totals[product][0] += new_available - available
        totals[product][1] += new_reserved - reserved

    columns = "product_id, zone_id, available_quantity, reserved_quantity, supplier_id"
    mutations = []
    for (product, zone), row in rows.items():
        mutations.append(("inventory_by_product_zone", columns, (product, zone, *row)))
        mutations.append(("inventory_by_zone", columns, (product, zone, *row)))
    for product, (available, reserved) in totals.items():
        if max(available, reserved) > MAX_QUANTITY:
            raise InvalidEvent(f"Суммарный остаток {product} превышает диапазон bigint")
        mutations.append(("inventory_by_product", "product_id, total_available, total_reserved, last_event_at",
                          (product, available, reserved, stamp)))
    if order:
        mutations.append(("orders_by_id", "order_id, status, items, last_event_at", order))
    return save_plan(session, event_id, offset, mutations, "processed")


def cluster():
    return Cluster(NODES, connect_timeout=5, control_connection_timeout=5)
