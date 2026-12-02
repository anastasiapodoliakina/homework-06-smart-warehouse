# Smart Warehouse · ДЗ №6

Запустите из этой папки:

```bash
docker-compose up
```

- [Swagger](http://localhost:8001/docs)
- [Grafana](http://localhost:3000/d/smart-warehouse)

## Модель и обработка

| Таблица | Partition key | Clustering key | Запрос |
| --- | --- | --- | --- |
| `inventory_by_product_zone` | `product_id` | `zone_id` | Остаток товара в одной зоне или все зоны товара |
| `inventory_by_product` | `product_id` | — | Общие доступный и зарезервированный остатки |
| `inventory_by_zone` | `zone_id` | `product_id` | Все товары зоны |
| `orders_by_id` | `order_id` | — | Статус и позиции конкретного заказа |
| `processed_events` | `event_id` | — | Проверка повтора и восстановление незавершённой записи |

Запросы выполняются по ключу партиции. Clustering key позволяет в той же партиции выбрать одну зону или товар. Сводные остатки вычисляются при обработке и читаются напрямую. Вместимость отсутствует во входных событиях, поэтому операции используют идентификатор зоны и остатки.

Consumer группы `warehouse-state-consumer` последовательно обрабатывает одну партицию. Это сохраняет порядок записи и позволяет обработать перенос между зонами и заказ из нескольких позиций одним logged batch. Время события проверяется для каждого затронутого товара и заказа. Если хотя бы для одного из них timestamp не новее сохранённого, пропускается всё событие.

Перед logged batch consumer сохраняет рассчитанные абсолютные значения с привязкой к offset. После рестарта он может повторить те же записи без повторного прибавления количества. Один batch записывает все затронутые представления и признак применения события. Cassandra доводит logged batch до полного применения, а параллельное чтение разных партиций во время записи может увидеть переходное состояние. Offset подтверждается после Cassandra или после подтверждённой публикации ошибки в DLQ. При временной недоступности инфраструктуры consumer повторяет операцию с текущим offset.

В Cassandra три узла в `datacenter1`, `NetworkTopologyStrategy` и RF=3. Для записи и чтения используется `QUORUM`: нужны две реплики, и чтение пересекается с успешной записью. Это дороже по задержке, чем `ONE`, но снижает риск прочитать устаревшие остатки после обработки. С одной остановленной репликой `ONE` и `QUORUM` доступны, а `ALL` требует три. В тесте сравнивайте уровни на одном запросе через `cqlsh`.

Опора на материалы курса: проектирование под запросы и согласованность из лекции про Cassandra, партиции, ручной commit и Schema Registry из лекции 9, обработка повторов и частичных сбоев из лекций 9–10.

## Проверка на защите

В общем Swagger для `PRODUCT_RECEIVED` достаточно этого тела. Если не передать `event_id` и `timestamp`, WMS заполнит их.

```json
{"event_type":"PRODUCT_RECEIVED","product_id":"SKU-001","zone_id":"ZONE-A","quantity":100}
```

1. **Остатки и заказ.** Приёмка 100 в ZONE-A, затем `PRODUCT_RESERVED` на 30. Переместите 20 через `PRODUCT_MOVED` с `zone_id: "ZONE-A"` и `to_zone_id: "ZONE-B"`. Отгрузите 10 из ZONE-A через `PRODUCT_SHIPPED`. Получится A: 40 доступно и 30 в резерве, B: 20 доступно. Отправьте `ORDER_CREATED` с `order_id` и списком `items`, где у позиции есть `product_id`, `zone_id` и `quantity` (например, 15). Затем `ORDER_COMPLETED` с тем же `order_id`. В A останется 25 доступных и 30 зарезервированных. Для `PRODUCT_RELEASED` укажите товар, зону и количество, для `INVENTORY_COUNTED` укажите `counted_quantity`.
2. **Повтор и представления.** Дважды отправьте одну приёмку нового товара с одним явно заданным `event_id`. Проверьте остаток через запросы товара по зоне, суммы по товару и товаров зоны. Количество увеличится один раз. После `docker compose restart consumer` проверьте остатки повторно.
3. **События вне порядка.** Для нового товара отправьте приёмку 100, отгрузку 20 и приёмку 50 с `timestamp` соответственно `2026-04-01T12:00:00Z`, `2026-04-01T12:05:00Z`, `2026-04-01T12:02:00Z`. Остаток останется 80.
4. **DLQ.** Отправьте `PRODUCT_SHIPPED` с `quantity: -5`, товаром и зоной. Затем отправьте валидное событие. Проверьте ошибку в DLQ и успешную обработку следующего события.
5. **Отказ узла.** Проверьте три `UN` через `docker exec cassandra-1 nodetool status`. Примите 200 единиц нового товара. Выполните `docker stop cassandra-2` и отправьте отгрузку 50. Остаток должен стать 150. Сравните `ONE`, `QUORUM` и `ALL` в CQL. Верните узел через `docker start cassandra-2` и дождитесь трёх `UN`.
6. **Lag.** Отправьте валидные события разных типов и проверьте метрики. Выполните `docker compose stop consumer`, затем отправьте не меньше шести событий. Lag считывается из Kafka через WMS, поэтому виден и при остановке consumer. Проверьте график и алерт. После `docker compose start consumer` lag должен вернуться к нулю.
7. **Avro.** Отправьте две приёмки для разных товаров. В V1 опустите `supplier_id`, в V2 укажите `"supplier_id":"SUP-001"`. В общем Swagger запросите остаток каждого товара по зоне. Для V1 поле будет `null`, для V2 — `SUP-001`. [Список версий subject в Schema Registry](http://localhost:8081/subjects/warehouse-events-warehouse.ProductReceived/versions).

Команды для DLQ и проверки уровня чтения:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic warehouse-events-dlq --partition 0 --offset earliest --timeout-ms 5000
docker exec -it cassandra-1 cqlsh
```

```sql
CONSISTENCY ONE;
SELECT * FROM warehouse.inventory_by_product WHERE product_id = 'SKU-006';
CONSISTENCY QUORUM;
SELECT * FROM warehouse.inventory_by_product WHERE product_id = 'SKU-006';
CONSISTENCY ALL;
SELECT * FROM warehouse.inventory_by_product WHERE product_id = 'SKU-006';
```

## Эволюция Avro

Для `ProductReceived` установлена совместимость `BACKWARD`. V2 добавляет nullable `supplier_id` с `default: null`. Kafka передаёт идентификатор writer schema вместе с сообщением. Consumer читает запись по этой схеме и использует `null` для записи V1 без нового поля. Колонка входит в обе проекции остатков по зонам.

Для новой версии сохраните имя Avro record и добавьте поле со значением по умолчанию. Добавьте файл схемы и зарегистрируйте его в том же subject после предыдущих версий. Schema Registry проверит совместимость при регистрации. Если поле нужно сохранять, подготовьте CQL-изменение и обновите consumer так, чтобы он принимал обе версии. После развёртывания consumer добавьте выбор новой схемы на стороне WMS и отправьте события обеих версий в `warehouse-events`.
