## Архитектура проекта

* **`postgres`** — БД с включённой логической репликацией (`wal_level=logical`). Инициализируется скриптом (`init.sql`).
* **`kafka`** — брокер сообщений в режиме KRaft.
* **`connect`** — коннектор `postgres-shop-connector`, отслеживающий изменения только в таблицах `public.users` и `public.orders` и отдающий JMX-метрики.
* **`debezium-client`** — приложение-консьюмер, читающий события из топиков `shop.public.users` и `shop.public.orders`.
* **`prometheus`** — сбора метрик с Kafka Connect.
* **`grafana`** — визуализация метрик.


### Структура репозитория

```text
DebeziumClient/
├── docker-compose.yaml                  # Оркестрация всех 6 сервисов
├── Dockerfile                           # Многоступенчатая сборка Java-консьюмера (JDK 25)
├── pom.xml                              # Зависимости Maven и сборка fat-JAR (maven-shade-plugin)
├── init.sql                             # Создание таблиц users, orders и тестовых записей
├── connector-config.json                # Конфигурация Debezium PostgreSQL Connector
├── prometheus.yml                       # Конфигурация сбора метрик Prometheus
├── jmx-exporter/                        # Агент и правила парсинга JMX-метрик Kafka Connect
│   ├── jmx_prometheus_javaagent.jar
│   └── kafka-connect.yml
└── src/main/
    ├── resources/
    │   └── application.properties       # Базовые настройки подключения к Kafka
    └── java/org/example/
        ├── Main.java                    # Точка входа, запуск потоков консьюмеров
        ├── config/
        │   └── KafkaModule.java         # DI-модуль Google Guice (биндинг свойств и консьюмеров)
        ├── consumer/
        │   ├── AbstractConsumerTask.java # Абстрактный базовый класс опроса топиков (poll, shutdown)
        │   └── CdcConsumerTask.java     # Типизированный обработчик CDC-событий
        ├── model/
        │   ├── DebeziumEvent.java       # Модель конверта Debezium (payload: op, before, after)
        │   ├── User.java                # DTO-модель таблицы users
        │   └── Order.java               # DTO-модель таблицы orders
        └── serde/
            └── DebeziumDeserializer.java # Типизированный Jackson-десериализатор
```

---

## Шаг 1. Подготовка и запуск инфраструктуры

### 1. Скачивание JMX Exporter (если папка `jmx-exporter` ещё не заполнена)
```bash
mkdir -p jmx-exporter
curl -L https://maven.org -o jmx-exporter/jmx_prometheus_javaagent.jar
```

### 2. Сборка и запуск контейнеров
Из корневой директории проекта выполните:
```bash
sudo docker compose up -d --build
```

Проверьте, что все 6 контейнеров перешли в статус `Up`:
```bash
sudo docker compose ps -a
```

---

## Шаг 2. Регистрация и проверка Debezium Connector
```bash
curl -i -X POST -H "Accept:application/json" -H "Content-Type:application/json" \
  http://localhost:8083/connectors/ -d @connector-config.json
```

### Проверка статуса коннектора
Убедиться, что и коннектор, и его джоба (`tasks[0]`) находятся в состоянии `"RUNNING"`:
```bash
curl -s http://localhost:8083/connectors/postgres-shop-connector/status
```
Ожидаемый ответ:
```json
{
  "name": "postgres-shop-connector",
  "connector": { "state": "RUNNING", "worker_id": "..." },
  "tasks": [{ "id": 0, "state": "RUNNING", "worker_id": "..." }],
  "type": "source"
}
```

### Проверка созданных топиков в Kafka
Убедиться, что в брокере создались топики только для таблиц `users` и `orders`:
```bash
sudo docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
```
В списке должны быть топики:`shop.public.users` и `shop.public.orders`.

---

## Шаг 3. Проверка получения данных консьюмером

### 1. Просмотр логов клиента
Подключитесь к выводу контейнера `debezium-client`:
```bash
sudo docker logs -f debezium-client
```
При старте консьюмер считает начальный снимок (`SNAPSHOT`) записей, добавленных скриптом `init.sql`.

### 2. Проверка операций `INSERT`, `UPDATE` и `DELETE`
В соседнем терминале выполните SQL-запросы к базе `shop_db`:
```bash
sudo docker exec -it postgres psql -U postgres -d shop_db -c "
INSERT INTO users (name, email) VALUES ('Иван Петров', 'ivan@test.ru');
INSERT INTO orders (user_id, product_name, quantity) VALUES (2, 'Монитор 27', 1);
UPDATE orders SET quantity = 3 WHERE id = 2;
DELETE FROM orders WHERE id = 2;
"
```
В терминале с логами `debezium-client` мгновенно отобразятся события с типом операции (`INSERT`, `UPDATE`, `DELETE`) и состоянием записи `before -> after`.

---

## Шаг 4. Настройка и проверка мониторинга

### 1. Проверка сбора метрик в Prometheus
* Откройте веб-интерфейс Prometheus: `http://localhost:9090/targets`
* Убедитесь, что для таргета `kafka-connect` (`connect:9404`) отображается статус **`UP`**.
* При необходимости сырые метрики можно проверить напрямую по адресу `http://localhost:9404/metrics`.

### 2. Настройка дашборда в Grafana
1. Открыть Grafana: `http://localhost:3000` (логин: `admin`, пароль: `1qaz@WSX`).
2. Перейти в **Connections → Data sources → Add data source → Prometheus**.
3. Указать URL: `http://prometheus:9090` и нажмите **Save & test**.
4. Создать дашборд (**Dashboards → New → New Dashboard → Add visualization**) с 3 графиками:
   * **Статус задач коннектора (`Stat`):** `kafka_connect_task_status` — мониторинг работоспособности (`1` = работает, `0` = остановлен/ошибка).
   * **Всего захвачено событий (`Stat` / `Time series`):** `debezium_postgres_totalnumberofeventsseen` — общий объём переданных изменений из БД.
   * **Скорость потока событий, events/sec (`Time series`):** `rate(debezium_postgres_totalnumberofeventsseen[1m])` — интенсивность передачи данных в реальном времени.
---